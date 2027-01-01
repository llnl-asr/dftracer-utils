# SPDX-License-Identifier: MIT
# Two changes of how doctest treats a crash on Windows. Run in the doctest
# source folder as a patch step.
# SEM_NOALIGNMENTFAULTEXCEPT hides alignment faults, in the test and in the
# programs that it starts, so a crash of a user passes in the tests.
# std::exit in a crashed worker runs the exit hooks, which wait for that worker,
# so the test hangs until its time limit.
set(file doctest/doctest.h)
file(READ ${file} text)
string(REPLACE " SEM_NOALIGNMENTFAULTEXCEPT |" "" text "${text}")
string(REPLACE "std::exit(EXIT_FAILURE)"
               "(std::fflush(stdout), std::_Exit(EXIT_FAILURE))" text
               "${text}")
string(REGEX MATCHALL "std::_Exit" exits "${text}")
list(LENGTH exits exit_count)
string(FIND "${text}" "SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX" found)
if(found EQUAL -1 OR NOT exit_count EQUAL 3)
  message(FATAL_ERROR "doctest_windows_faults: ${file} has changed")
endif()
file(WRITE ${file} "${text}")
