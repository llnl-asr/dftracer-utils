# SPDX-License-Identifier: MIT
function(target_enable_coroutine target)
  # Enable C++20 coroutines support Modern C++20 compilers support coroutines
  # natively without special flags Only older GCC (< 11) needs -fcoroutines flag
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS "11.0")
      target_compile_options(${target} PRIVATE -fcoroutines)
    endif()
  endif()
  # Clang (including Apple Clang) supports C++20 coroutines natively No flags
  # needed for Clang >= 14 or Apple Clang >= 13 -fcoroutines-ts is deprecated
  # and should not be used
endfunction()

function(target_disable_exceptions target)
  if(MSVC)
    # The standard library then has no try of its own.
    target_compile_definitions(${target} PRIVATE _HAS_EXCEPTIONS=0)
  else()
    target_compile_options(${target}
                           PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
  endif()
endfunction()

function(target_enable_coverage target ENABLE_COVERAGE)
  if(ENABLE_COVERAGE)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
      target_compile_options(${target} PRIVATE --coverage)
      target_compile_options(${target} PRIVATE --coverage -fprofile-arcs
                                               -ftest-coverage)
    elseif(MSVC)
      target_compile_options(${target} PRIVATE /LTCG:incremental /Zi)
    endif()
  endif()
endfunction()

function(create_venv_symlink target_name)
  file(
    GENERATE
    OUTPUT ${CMAKE_BINARY_DIR}/symlink_${target_name}.sh
    CONTENT
      "echo -- Installing: symlink ${CMAKE_INSTALL_VENV_BIN_DIR}/$<TARGET_FILE_NAME:${target_name}> from ${CMAKE_INSTALL_BINDIR}/$<TARGET_FILE_NAME:${target_name}>;ln -sf ${SKBUILD_PLATLIB_DIR}/${CMAKE_INSTALL_BINDIR}/$<TARGET_FILE_NAME:${target_name}> ${CMAKE_INSTALL_VENV_BIN_DIR}/$<TARGET_FILE_NAME:${target_name}>"
  )
  install(
    CODE "execute_process(
                COMMAND bash -c \"set -e
                mkdir -p ${CMAKE_INSTALL_VENV_BIN_DIR}
                chmod +x ${CMAKE_BINARY_DIR}/symlink_${target_name}.sh
                . ${CMAKE_BINARY_DIR}/symlink_${target_name}.sh
                \")")
endfunction()

function(print_all_variables)
  message(STATUS "CMake Variables:")
  get_cmake_property(_variableNames VARIABLES)
  list(SORT _variableNames)

  foreach(_variableName ${_variableNames})
    message(STATUS "${_variableName}=${${_variableName}}")
  endforeach()
endfunction()
