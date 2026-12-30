# SPDX-License-Identifier: MIT
# Keeps Vectorscan from building its double shufti, the search for a pair of
# byte classes. The one of 5.4.12 to 5.4.14 skips bytes that matter, on x86 and
# on ARM, so `b\s*$` missed a value that ends in "b " and `A.*\S$` found one
# that ends in "\t\n". The single-byte searches take its place. Drop this file
# with the first release after 5.4.14, which has the fix (pull request 446).
# Run in the Vectorscan source folder as a patch step.
function(replace_once file from to)
  file(READ ${file} text)
  string(FIND "${text}" "${to}" done)
  if(NOT done EQUAL -1)
    return()
  endif()
  string(FIND "${text}" "${from}" found)
  if(found EQUAL -1)
    message(FATAL_ERROR "vectorscan_double_shufti: ${file} has changed")
  endif()
  string(REPLACE "${from}" "${to}" text "${text}")
  file(WRITE ${file} "${text}")
endfunction()

replace_once(src/nfa/accelcompile.cpp "if (outs1 < outs2 && outs1 <= 2) {"
             "if (false && outs1 < outs2 && outs1 <= 2) {")
replace_once(
  src/nfa/accel_dfa_build_strat.cpp
  "if (double_byte_ok(info) &&\n        shuftiBuildDoubleMasks("
  "if (false && double_byte_ok(info) &&\n        shuftiBuildDoubleMasks(")
