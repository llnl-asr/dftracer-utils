# SPDX-License-Identifier: MIT
# Takes SEM_NOALIGNMENTFAULTEXCEPT out of the error mode that doctest sets on
# Windows. The flag hides alignment faults, in the test and in the programs that
# it starts, so a crash of a user passes in the tests.
# Run in the doctest source folder as a patch step.
set(file doctest/doctest.h)
file(READ ${file} text)
string(REPLACE " SEM_NOALIGNMENTFAULTEXCEPT |" "" text "${text}")
string(FIND "${text}" "SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX" found)
if(found EQUAL -1)
  message(FATAL_ERROR "doctest_alignment_faults: ${file} has changed")
endif()
file(WRITE ${file} "${text}")
