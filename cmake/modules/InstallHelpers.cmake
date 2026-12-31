# SPDX-License-Identifier: MIT
# InstallHelpers.cmake - Utility for creating pkg-config files

include(GNUInstallDirs)

#[=[
Creates and installs a pkg-config file for a target.
#]=]
function(create_pkgconfig_file)
  set(options "")
  set(oneValueArgs
      TARGET
      NAME
      VERSION
      DESCRIPTION
      URL
      REQUIRES
      LIBS_PRIVATE
      CFLAGS_PRIVATE)
  set(multiValueArgs "")

  cmake_parse_arguments(PKG "${options}" "${oneValueArgs}" "${multiValueArgs}"
                        ${ARGN})

  # Use NAME if provided, otherwise use TARGET for both name and library
  if(NOT PKG_NAME)
    set(PKG_NAME ${PKG_TARGET})
  endif()

  # Generate pkg-config file content
  set(PC_CONTENT "")
  foreach(dir PREFIX FULL_INCLUDEDIR)
    file(RELATIVE_PATH PC_${dir} "${CMAKE_INSTALL_FULL_LIBDIR}/pkgconfig"
         "${CMAKE_INSTALL_${dir}}")
    string(REGEX REPLACE "/$" "" PC_${dir} "${PC_${dir}}")
  endforeach()
  string(APPEND PC_CONTENT "prefix=\${pcfiledir}/${PC_PREFIX}\n")
  string(APPEND PC_CONTENT "exec_prefix=\${prefix}\n")
  string(APPEND PC_CONTENT "libdir=\${pcfiledir}/..\n")
  string(APPEND PC_CONTENT "includedir=\${pcfiledir}/${PC_FULL_INCLUDEDIR}\n")
  string(APPEND PC_CONTENT "\n")
  string(APPEND PC_CONTENT "Name: ${PKG_NAME}\n")
  string(APPEND PC_CONTENT "Description: ${PKG_DESCRIPTION}\n")
  string(APPEND PC_CONTENT "Version: ${PKG_VERSION}\n")

  if(PKG_URL)
    string(APPEND PC_CONTENT "URL: ${PKG_URL}\n")
  endif()

  if(PKG_REQUIRES)
    string(APPEND PC_CONTENT "Requires: ${PKG_REQUIRES}\n")
  endif()

  # pkg-config 0.29 prints Libs.private before Libs, so an archive that reads
  # once needs the library named first here too.
  if(PKG_LIBS_PRIVATE)
    string(APPEND PC_CONTENT
           "Libs.private: -l${PKG_TARGET} ${PKG_LIBS_PRIVATE}\n")
  endif()

  if(PKG_CFLAGS_PRIVATE)
    string(APPEND PC_CONTENT "Cflags.private: ${PKG_CFLAGS_PRIVATE}\n")
  endif()

  set(pc_libs "-L\${libdir} -l${PKG_TARGET}")
  set(pc_cflags "-I\${includedir}")
  if(EMSCRIPTEN)
    string(APPEND pc_libs " -pthread -m64")
    string(APPEND pc_cflags " -D__trivial_abi__= -pthread -m64")
  endif()
  if(WIN32 AND NOT PKG_TARGET MATCHES "_static$")
    string(APPEND pc_cflags " -DDFTRACER_UTILS_SHARED")
  endif()
  string(APPEND PC_CONTENT "Libs: ${pc_libs}\n")
  string(APPEND PC_CONTENT "Cflags: ${pc_cflags}\n")

  # Write pkg-config file using NAME for the filename
  set(PC_FILE "${CMAKE_CURRENT_BINARY_DIR}/${PKG_NAME}.pc")
  file(WRITE ${PC_FILE} ${PC_CONTENT})

  # Install pkg-config file
  install(FILES ${PC_FILE} DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)
endfunction()
