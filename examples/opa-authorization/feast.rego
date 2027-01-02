# Connects Feast to the `allow` rule in policy.rego. You should not need to change it.
#
# Feast asks about several resources and actions at once. This evaluates `allow` for one
# resource and one action at a time, so a policy cannot permit an UPDATE by accident
# because the same request also asks for DESCRIBE.
package feast

allowed contains i if {
	some i, resource in input.resources
	count(input.actions) > 0
	every action in input.actions {
		allow with input.resource as resource
			with input.action as action
	}
}
