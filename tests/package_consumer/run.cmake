# SPDX-License-Identifier: MIT
# Configures, builds and runs the consumer project against the installed tree.
# VARIANTS lists the variants to check; each must give every program.
# A TOOLCHAIN_FILE names its own compilers; RUNNER runs what it builds, and
# SUFFIX ends the names of the programs.
file(REMOVE_RECURSE "${WORK_DIR}")
if(TOOLCHAIN_FILE)
  set(compilers "-DCMAKE_TOOLCHAIN_FILE=${TOOLCHAIN_FILE}"
                "-DCMAKE_FIND_ROOT_PATH=${PREFIX}")
else()
  set(compilers "-DCMAKE_C_COMPILER=${C_COMPILER}"
                "-DCMAKE_CXX_COMPILER=${CXX_COMPILER}")
endif()
execute_process(
  COMMAND
    "${CMAKE_COMMAND}" -S "${SOURCE_DIR}" -B "${WORK_DIR}" -G "${GENERATOR}"
    "-DCMAKE_PREFIX_PATH=${PREFIX}" ${compilers} "-DCMAKE_C_FLAGS=${C_FLAGS}"
    "-DCMAKE_CXX_FLAGS=${CXX_FLAGS}"
    "-DCMAKE_EXE_LINKER_FLAGS=${LINKER_FLAGS}" "-DVARIANTS=${VARIANTS}"
  RESULT_VARIABLE rc)
if(rc)
  message(FATAL_ERROR "the consumer project does not configure: ${rc}")
endif()
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${WORK_DIR}"
                RESULT_VARIABLE rc)
if(rc)
  message(FATAL_ERROR "the consumer project does not build: ${rc}")
endif()
file(
  WRITE "${WORK_DIR}/trace.pfw"
  "{\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":1,\"ts\":10,\"dur\":5,\"ph\":\"X\",\"args\":{}}\n"
)
file(
  ARCHIVE_CREATE
  OUTPUT "${WORK_DIR}/trace.pfw.gz"
  PATHS "${WORK_DIR}/trace.pfw"
  FORMAT raw
  COMPRESSION GZip)
foreach(variant ${VARIANTS})
  foreach(program filter_consumer_${variant} bundle_consumer_${variant}
                  formats_consumer_${variant} arrow_consumer_${variant})
    if(NOT EXISTS "${WORK_DIR}/${program}${SUFFIX}")
      message(FATAL_ERROR "the installed packages gave no ${program}")
    endif()
    execute_process(COMMAND ${RUNNER} "${WORK_DIR}/${program}${SUFFIX}"
                            "${WORK_DIR}/trace.pfw.gz" RESULT_VARIABLE rc)
    if(rc)
      message(FATAL_ERROR "${program} failed: ${rc}")
    endif()
  endforeach()
endforeach()
