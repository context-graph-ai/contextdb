# shellcheck shell=bash
# The checks of event_delivery.qnt and sink_turns.qnt. ../check.sh reads this list.
file=sink_turns.qnt
turns=eachSinkKeepsGettingTurns
holds $file sink_turns temporal $turns
# The flag is cleared when a look begins, so a run can miss it.
breaks $file sink_turns temporal $turns 'looking: true, wake: false,' 'looking: true, putOff: false, wake: false,'
# The look reads the shared flag, which one raised flag then keeps up for ever.
breaks $file sink_turns temporal $turns 'if (s.away or s.running.size() >= Places)' 'if (s.putOff or s.away or s.running.size() >= Places)'
# A look that was cut short clears the flag.
breaks $file sink_turns temporal $turns 'putOff: s.putOff' 'putOff: false'

file=event_delivery.qnt
delivery() { holds $file event_delivery temporal "$1"; }
broken() { breaks $file event_delivery temporal "$@"; }
delivery mySinkNeverUsesAStaleLiveValue
delivery liveInputEventuallyDeliversAmidUnrelatedWrites
delivery savedInputEventuallyDeliversAmidUnrelatedWrites
delivery mySinkEventuallyDeliversAfterTheWriterStops
delivery myCallbackUsesTheGrantAtAdmission
delivery myCallbackIsAdmittedAmidUnrelatedWrites
delivery myCallbackAdmissionIsDecidedAfterTheWriterStops
delivery purgedInputIsNeverUsed

keep='val canKeepPosition = not(s.purged)'
again='val mustPrepareAgain = s.overtaken and s.input != "saved"'
# Live input is not read again under the commit lock.
broken mySinkNeverUsesAStaleLiveValue "$again" 'val mustPrepareAgain = false'
broken myCallbackUsesTheGrantAtAdmission "$again" 'val mustPrepareAgain = false'
# Any commit in between turns the delivery away.
broken liveInputEventuallyDeliversAmidUnrelatedWrites "$keep" 'val canKeepPosition = not(s.overtaken) or s.input == "saved"'
broken savedInputEventuallyDeliversAmidUnrelatedWrites "$keep" 'val canKeepPosition = not(s.overtaken)'
broken myCallbackIsAdmittedAmidUnrelatedWrites "$keep" 'val canKeepPosition = not(s.overtaken) or s.input == "saved"'
# The delivery is turned away once the writer has stopped.
broken mySinkEventuallyDeliversAfterTheWriterStops "$keep" 'val canKeepPosition = not(s.quiet)'
broken myCallbackAdmissionIsDecidedAfterTheWriterStops "$keep" 'val canKeepPosition = not(s.quiet)'
# A PURGE in between goes unnoticed.
broken purgedInputIsNeverUsed "$keep" 'val canKeepPosition = true'
