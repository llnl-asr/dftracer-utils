# SPDX-License-Identifier: MIT
# Resets the repeat count when scan_prefix() of the PCRE2 JIT goes back to an
# earlier branch. The count of a `.{3}` stayed for the next character or class
# of that branch, so the search for a start skipped rows that match: `d?y.{3}`
# did not find "cydbx". PCRE2 has the same fix after 10.48, so drop this file
# with the next version. Run in the PCRE2 source folder as a patch step.
set(file src/pcre2_jit_compile.c)
set(back "    chars = chars_stack[stack_ptr];\n")
file(READ ${file} text)
string(FIND "${text}" "${back}    repeat = 1;\n" done)
if(done EQUAL -1)
  string(FIND "${text}" "${back}" found)
  if(found EQUAL -1)
    message(FATAL_ERROR "pcre2_scan_prefix_repeat: ${file} has changed")
  endif()
  string(REPLACE "${back}" "${back}    repeat = 1;\n" text "${text}")
  file(WRITE ${file} "${text}")
endif()
