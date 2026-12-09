---
title: Role-Based Access Control for RAG with Feast
description: How to keep an LLM honest about who is allowed to see which documents, by enforcing organizational roles at the retrieval layer.
date: 2026-12-09
authors: ["Nikhil Kathole"]
---

<div class="hero-image">
  <img src="/images/blog/rbac-architecture.jpg" alt="Role-Based Access Control for RAG with Feast" loading="lazy">
</div>

A few months ago we wrote about [Retrieval Augmented Generation with Feast](./rag-with-feast) — how a feature
store gives production RAG the parts it has always been good at (ingestion, transformation, lineage, serving) and adds
vector similarity search on top. That post answered the question *"how do I retrieve the right documents for my LLM?"*

This post answers the question that every enterprise asks right after: **"how do I stop the LLM from retrieving documents
the user isn't allowed to see?"**

## The problem: one corpus, many audiences

Picture an internal assistant at a mid-sized company. The knowledge it can draw on includes:

- **Public & general docs** — the employee handbook, onboarding guides, published policies. Everyone should see these.
- **Engineering docs** — design records, runbooks, incident write-ups. Engineering and SRE, not the whole company.
- **Financial reports** — board decks, unreleased quarterly numbers. Finance and executives only.
- **Customer data** — support transcripts, account notes, PII. Support and account teams, under strict controls.
- **HR records** — compensation, performance reviews. HR and a given person's own manager.

If you drop all of that into a single vector index and wire it to an LLM, you have built a very efficient leak. A support
engineer asks an innocent question, the retriever does its job, and three chunks of an unreleased earnings report land in
the prompt. The model has no idea those chunks were off-limits — it only sees text that scored well against the query.

This is the uncomfortable truth about naive RAG: **the retriever is the access-control boundary, and by default it has no
concept of access control.** Semantic similarity is blind to organizational role. Vector databases happily return the
nearest neighbors regardless of who is asking.

So the real question isn't *"can I do RBAC on RAG data?"* It's *"where does the permission check live, and how do I keep it
in sync with the data as it changes?"* Bolting an `if user.role == ...` check onto your application code is fragile: every
new dataset, every new app, and every new retrieval path has to remember to re-implement it. What you want is for the
access policy to live **with the data**, enforced at the serving layer, so every consumer inherits it for free.

That is exactly what Feast's permissions framework does. Feast [launched RBAC](./feast-launches-rbac) to govern access to
feature store resources with granular authorization policies — and those same policies apply directly to the feature views
that power your RAG pipeline.

## A quick recap: RAG in Feast

In the [original post](./rag-with-feast), the RAG pipeline looks like this inside Feast:

1. You model your document chunks as a **`FeatureView`** over a data source, with one field flagged as the embedding vector.
2. You configure a **vector-capable online store** (the post uses [Milvus](https://milvus.io/)).
3. You `feast apply` to register everything, `write_to_online_store(...)` to ingest, and `retrieve_online_documents_v2(...)`
   to do similarity search at query time.

The feature definition is roughly:

```python
from datetime import timedelta
from feast import Entity, FeatureView, Field, FileSource
from feast.types import Array, Float32, String, ValueType

document = Entity(
    name="document_id",
    value_type=ValueType.INT64,
)

source = FileSource(
    file_format=ParquetFormat(),
    path="./data/my_data.parquet",
    timestamp_field="event_timestamp",
)

city_embeddings_feature_view = FeatureView(
    name="city_embeddings",
    entities=[document],
    schema=[
        Field(
            name="vector",
            dtype=Array(Float32),
            vector_index=True,
            vector_search_metric="COSINE",
        ),
        Field(name="state", dtype=String),
        Field(name="sentence_chunks", dtype=String),
        Field(name="wiki_summary", dtype=String),
    ],
    source=source,
    ttl=timedelta(hours=2),
)
```

And retrieval at query time:

```python
context = store.retrieve_online_documents_v2(
    features=[
        "city_embeddings:vector",
        "city_embeddings:sentence_chunks",
        "city_embeddings:state",
    ],
    query=query_embedding,
    top_k=3,
    distance_metric="COSINE",
).to_df()
```

Hold on to one detail from that post: in its benefits list, **"Role-Based Access Control (RBAC) to govern access"** was
one of the ten reasons to use Feast for RAG. This post expands that one line into a design.

## The key idea: model each dataset as its own secured resource

Here is the mental shift that makes RBAC on RAG tractable in Feast.

Instead of one giant feature view, **give each sensitivity tier its own feature view** (or a small set of them). Each
becomes a distinct, nameable, taggable resource that you can attach a permission to:

- `public_docs_embeddings`
- `engineering_docs_embeddings`
- `finance_reports_embeddings`
- `customer_data_embeddings`
- `hr_records_embeddings`

Now "who can read the finance reports" is a property of the `finance_reports_embeddings` feature view, declared once, in
code, and enforced by the Feast server for *every* client that connects — your RAG app, a notebook, a batch job, anything.

The unit of access control in Feast is the **`Permission`** object. A permission ties together three things:

- **which resources** it applies to (by type, by name pattern, and/or by required tags),
- **which actions** are allowed (read online, read offline, write, describe, create/update/delete…),
- **a policy** that decides whether a given authenticated user qualifies — most commonly `RoleBasedPolicy(roles=[...])`.

## Defining the permissions

Let's wire up the use case. We'll use `RoleBasedPolicy`, where the roles come from your identity provider
(OIDC/Keycloak/Entra ID) or from Kubernetes RBAC — more on that below.

```python
from feast import FeatureView
from feast.permissions.action import READ, AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy

# 1. Everyone can read the public corpus.
public_reader = Permission(
    name="public-docs-reader",
    types=[FeatureView],
    name_patterns="public_.*",
    policy=RoleBasedPolicy(roles=["employee"]),
    actions=[AuthzedAction.DESCRIBE, *READ],
)

# 2. Engineering docs: only engineering and SRE.
engineering_reader = Permission(
    name="engineering-docs-reader",
    types=[FeatureView],
    name_patterns="engineering_.*",
    policy=RoleBasedPolicy(roles=["engineering", "sre"]),
    actions=[AuthzedAction.DESCRIBE, *READ],
)

# 3. Finance reports: finance and executives only.
finance_reader = Permission(
    name="finance-reports-reader",
    types=[FeatureView],
    name_patterns="finance_.*",
    policy=RoleBasedPolicy(roles=["finance", "executive"]),
    actions=[AuthzedAction.DESCRIBE, *READ],
)

# 4. Customer data: tag-based instead of name-based, so any
#    resource marked with this tag is covered automatically.
customer_data_reader = Permission(
    name="customer-data-reader",
    types=[FeatureView],
    required_tags={"data_class": "customer_pii"},
    policy=RoleBasedPolicy(roles=["support", "account_management"]),
    actions=[AuthzedAction.DESCRIBE, *READ],
)
```

A few things worth noticing:

- **`name_patterns`** is a regex (it accepts a `str` or a `list[str]`) matched against the resource name. Naming your
  feature views by tier — `finance_reports_embeddings` — lets one permission cover a whole family of datasets.
- **`required_tags`** matches against the tags you put on the feature view. This is often the cleaner lever for something
  like PII, because it travels with the resource no matter what it's named. You'd tag the view like
  `tags={"data_class": "customer_pii"}` in its definition.
- **`actions=[AuthzedAction.DESCRIBE, *READ]`** means "you can see that this resource exists and read it from the online
  and offline stores." For a RAG retrieval path, `read_online` is the action that matters; `READ` is the convenient
  grouping that bundles `read_online` and `read_offline`.
- You'd typically pair readers with a narrower **writer** permission so that only an ingestion service can push new chunks:

```python
finance_ingestor = Permission(
    name="finance-reports-ingestor",
    types=[FeatureView],
    name_patterns="finance_.*",
    policy=RoleBasedPolicy(roles=["ingestion_service"]),
    actions=[AuthzedAction.WRITE],
)
```

Run `feast apply` and these permissions are registered alongside your feature views. You can inspect them with the
`feast permissions` CLI, which lists the registered permissions and shows which resources each one matches — and,
importantly, which resources *no* permission covers.

## Turning authorization on

None of this is enforced until you enable an auth type in `feature_store.yaml`. The default is `no_auth`, which is for local
development only:

```yaml
project: rag
auth:
  type: no_auth
```

You have two real options for production.

### Option A: OIDC (Keycloak, Entra ID, Okta, …)

The server validates a JWT from your identity provider and reads the user's roles out of the token. Server side:

```yaml
project: rag
auth:
  type: oidc
  client_id: _CLIENT_ID_
  auth_discovery_url: _OIDC_SERVER_URL_/realms/master/.well-known/openid-configuration
```

The roles in your `RoleBasedPolicy(roles=[...])` must match the role names the provider puts in the token. For Keycloak
that's `resource_access.<client_id>.roles`; for Entra ID it's the top-level `roles` claim. A decoded token for "alice", a
member of the finance team, might look like:

```json
{
  "preferred_username": "alice",
  "resource_access": {
    "app": {
      "roles": ["finance"]
    }
  },
  "groups": ["data-team"]
}
```

With the `finance-reports-reader` permission above, alice can retrieve finance chunks; a user whose token carries only
`["support"]` cannot — the retrieval call against `finance_reports_embeddings` is rejected at the server before any vectors
are searched.

**Role matching is case-sensitive**, so `Finance` and `finance` are different roles. Keep a single source of truth for role
names.

The client just needs to present a token. A common pattern:

```yaml
project: rag
auth:
  type: oidc
  token_env_var: FEAST_OIDC_TOKEN
```

### Option B: Kubernetes RBAC

If you're already running on Kubernetes/OpenShift, Feast can reuse [Kubernetes
RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac) directly. The client presents its service-account
token; the server does a Kubernetes `TokenReview` to resolve the caller's groups and namespaces, then maps them to
Kubernetes `Role`s. The role names in your Feast `Permission` objects must correspond to Kubernetes RBAC `Role` names.

```yaml
project: rag
auth:
  type: kubernetes
```

In both cases the principle is the same: **Feast doesn't invent identities.** It leans on the identity provider you already
run, and translates its roles into retrieval-time decisions.

## Where the check actually happens

This is the part that makes the design trustworthy. Permission enforcement happens **at the Feast servers**, not in your
application code:

- the **online feature server** (REST) — this is the one your RAG app hits for `retrieve_online_documents_v2`,
- the **offline feature server** (Arrow Flight) — for `get_historical_features`, e.g. building fine-tuning datasets,
- the **registry server** (gRPC).

Because the gate is at the serving layer, **every** client inherits it. Your production RAG service, an analyst's notebook,
a nightly evaluation job — none of them can retrieve `finance_reports_embeddings` unless the caller's token carries a role
your permission allows. There is no code path that quietly skips the check, because the check isn't in the code path — it's
in the server.

> One caveat: enforcement lives in the Python servers. If you run Feast with a purely local provider (no server), there's
> nothing to enforce against. RBAC-protected RAG means a **deployed Feast server** sitting between your app and the stores.

## The end-to-end flow for the use case

Putting it together, a role-aware RAG request looks like this:

1. **User authenticates** to your app via your IdP and gets a JWT (or rides a Kubernetes service-account identity).
2. **Your RAG service forwards that identity** to Feast — it does *not* use a single all-powerful service account. The
   user's token is what reaches the online feature server.
3. **The user asks a question.** You embed the query and call the feature server once per relevant feature view —
   `retrieve_online_documents_v2` searches a **single** feature view per request, so you query each candidate tier
   separately.
4. **Feast authorizes each request** against the registered permissions and the caller's roles. If the user's roles don't
   permit a view, the server **rejects** that request with a `403` / `ACCESS_DENIED` error — it does not silently return a
   filtered subset. Your service catches that error and skips the view, so a support engineer's query never pulls finance or
   HR chunks.
5. **Only authorized chunks enter the prompt.** The LLM generates its answer from the chunks that came back from views the
   user was allowed to read, so the model physically cannot cite what the user couldn't see.

The crucial property: **the permission boundary sits in front of the vector search, not after it.** You're not retrieving
everything and then trying to redact — you're never retrieving the forbidden chunks in the first place. That also means no
sensitive text transits your application or sits in a prompt log it shouldn't.

A sketch of the retrieval layer. The key moves: talk to a **deployed feature server** (that's where permissions are
enforced), forward the **caller's own token** on every request so the server authorizes as *this user* rather than a shared
service account, and query **one feature view at a time** — handling an authorization failure explicitly rather than
assuming the server filters for you.

```python
import requests

FEATURE_SERVER_URL = "https://feast-feature-server.internal"

# Each sensitivity tier is its own feature view. A given question might touch
# several, so we try each candidate in turn.
CANDIDATE_VIEWS = ["public_docs_embeddings", "finance_reports_embeddings"]


def answer(question: str, user_token: str) -> str:
    query_embedding = embed(question)
    chunks: list[str] = []

    for view in CANDIDATE_VIEWS:
        resp = requests.post(
            f"{FEATURE_SERVER_URL}/search",
            # The CALLER's token rides on the request, so the server authorizes
            # this retrieval as *this user*, never a shared application identity.
            headers={"Authorization": f"Bearer {user_token}"},
            json={
                "api_version": 2,
                # retrieve_online_documents_v2 supports a SINGLE feature view
                # per call, so each request names exactly one.
                "features": [f"{view}:vector", f"{view}:chunk"],
                "query": query_embedding,
                "top_k": 5,
                "distance_metric": "COSINE",
            },
        )

        if resp.status_code == 403:
            # This user's roles don't permit this view. Feast REJECTS the
            # request (ACCESS_DENIED) — it does not silently drop the view —
            # so we skip it explicitly and move on.
            continue
        resp.raise_for_status()

        # `/search` returns the requested feature columns plus metadata;
        # pull out the chunk-text column for the prompt.
        chunks.extend(extract_chunk_column(resp.json()))

    return call_llm(question, context=chunks)
```

If you'd rather keep retrieval in-process, construct the `FeatureStore` against a **remote** online store
(`online_store: type: remote`) with the `auth` section configured, and pass the caller's token through that supported
authentication path — do not call `FeatureStore(repo_path=".")` with a local provider, which has no server to enforce
against and would run every search under one shared identity.

## Why do this in the feature store instead of the app

You *could* enforce all of this in application code. Here's why the feature store is the better home for it:

- **One policy, every consumer.** Define the rule once; the RAG app, notebooks, batch jobs, and future apps all inherit it.
  No per-app re-implementation to drift out of sync.
- **Policy lives with the data and its lineage.** The same registry that knows how `finance_reports_embeddings` is built
  also knows who may read it. When you audit "who can see the board deck," you read one `Permission`, not scattered
  middleware.
- **Enforced at the boundary that matters.** The retriever is where the leak would happen, and the retriever is exactly
  where the check runs.
- **Online *and* offline are both covered.** The same roles that gate live retrieval also gate `get_historical_features`,
  so you can't accidentally pull restricted chunks into a fine-tuning dataset.
- **It rides your existing identity system.** Roles come from Keycloak/Entra/Okta or Kubernetes RBAC — the same groups your
  IT org already manages.

## A short checklist

If you're building role-aware RAG on Feast:

- Split your corpus into feature views **by sensitivity tier**, named or tagged consistently.
- Write a `Permission` per tier with `RoleBasedPolicy`, granting `[DESCRIBE, *READ]` to the right roles.
- Add separate `WRITE` permissions so only ingestion services can push chunks.
- Turn on `auth` (`oidc` or `kubernetes`) in `feature_store.yaml` — remember `no_auth` enforces nothing.
- Run a **deployed Feast server**; local providers don't enforce.
- Propagate the **end-user's** identity to Feast; don't collapse everyone into one service account.
- Never ship an **empty** permission set — that's the one state where everything is open. Use `feast permissions` to
  confirm each sensitive tier is actually matched by the policy you intended.

## Closing

RAG makes an LLM useful on your private data. RBAC makes it *safe* to point at your private data. Feast lets you express both
in the same place: the feature views that define what gets retrieved, and the permissions that define who may retrieve them —
declared in code, versioned in the registry, and enforced at the serving layer for every client, every time.

The retriever was always your access-control boundary. With Feast, it can finally act like one.

To learn more, see the Feast [Permissions concept](https://docs.feast.dev/getting-started/concepts/permission),
[Authorization manager](https://docs.feast.dev/getting-started/components/authz_manager), [RBAC
architecture](https://docs.feast.dev/getting-started/architecture/rbac), and [Kubernetes auth
setup](https://docs.feast.dev/reference/kubernetes_auth_setup). Join the conversation on
[Slack](https://communityinviter.com/apps/feastdev/feast-the-open-source-feature-store) or
[GitHub](https://github.com/feast-dev/feast).
