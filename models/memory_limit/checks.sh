# shellcheck shell=bash
# The checks of background_jobs.qnt. ../check.sh reads this list.
file=background_jobs.qnt
for module in equalJobs smallBesideLarge; do
  holds $file $module invariant onlyOneJobUsesTheIncludedStack
  holds $file $module invariant jobsStayWithinTheirMemory
  holds $file $module invariant jobsThatShareStayWithinTheHalf
  holds $file $module temporal eachJobKeepsSaving

  # The flag is cleared when a look begins, so a run can miss it.
  breaks $file $module temporal eachJobKeepsSaving 'looking: true, away: false' 'looking: true, putOff: false, away: false'
  # A run does not look at the flag.
  breaks $file $module temporal eachJobKeepsSaving 'or ((s.whole or isSink(i)) and s.putOff)' ''
  # A run that shares may take the whole room.
  breaks $file $module invariant jobsThatShareStayWithinTheHalf 'val cap = if (s.whole) Whole else Half' 'val cap = Whole'
done
# A job starts beside one that has the whole room, and takes that room from it.
breaks $file smallBesideLarge temporal eachJobKeepsSaving 'if (not(alone) and s.whole)' 'if (false)'
# Memory is granted without a limit.
breaks $file equalJobs invariant jobsStayWithinTheirMemory 'if (used + bytes <= cap)' 'if (true)'
# Two jobs of one look both use the included stack.
breaks $file equalJobs invariant onlyOneJobUsesTheIncludedStack 'allowance: false, due:' 'allowance: s.allowance, due:'
