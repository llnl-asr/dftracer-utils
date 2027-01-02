# SPDX-License-Identifier: MIT
# CompilerWarnings.cmake Function to enable comprehensive compiler warnings for
# a target

function(target_set_warnings TARGET_NAME)
  if(MSVC)
    # MSVC warnings
    target_compile_options(
      ${TARGET_NAME}
      PRIVATE /W4 # Enable level 4 warnings
              /permissive- # Disable non-conforming code
              /w14242 # 'identifier': conversion from 'type1' to 'type1',
                      # possible loss of data
              /w14254 # 'operator': conversion from 'type1:field_bits' to
                      # 'type2:field_bits', possible loss of data
              /w14263 # 'function': member function does not override any base
                      # class virtual member function
              /w14265 # 'classname': class has virtual functions, but destructor
                      # is not virtual
              /w14287 # 'operator': unsigned/negative constant mismatch
              /we4289 # nonstandard extension used: 'variable': loop control
                      # variable declared in the for-loop is used outside the
                      # for-loop scope
              /w14296 # 'operator': expression is always 'boolean_value'
              /w14311 # 'variable': pointer truncation from 'type1' to 'type2'
              /w14545 # expression before comma evaluates to a function which is
                      # missing an argument list
              /w14546 # function call before comma missing argument list
              /w14547 # 'operator': operator before comma has no effect;
                      # expected operator with side-effect
              /w14549 # 'operator': operator before comma has no effect; did you
                      # intend 'operator'?
              /w14555 # expression has no effect; expected expression with
                      # side-effect
              /w14619 # pragma warning: there is no warning number 'number'
              /w14640 # Enable warning on thread un-safe static member
                      # initialization
              /w14826 # Conversion from 'type1' to 'type_2' is sign-extended.
                      # This may cause unexpected runtime behavior.
              /w14905 # wide string literal cast to 'LPSTR'
              /w14906 # string literal cast to 'LPWSTR'
              /w14928 # illegal copy-initialization; more than one user-defined
                      # conversion has been implicitly applied
              $<$<COMPILE_LANGUAGE:CXX>:/wd4033> # A coroutine that never ends
                                                 # has no co_return
              /wd4251 # A private member of an exported class is not exported
              /wd4268 # A constant is filled with zeros, as asked
              /wd4324 # alignas pads the struct, as asked
              /wd4459 # A local hides a global, which -Wshadow checks
              /wd4506 # A [[noreturn]] function of a template
              /wd4702 # Code after an if constexpr that always returns
              /wd4714 # Boost marks a function __forceinline that is too large
              /wd4756 # A constant made to overflow to infinity
    )
    # clang-cl takes the headers of the system as such on its own.
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
      target_compile_options(${TARGET_NAME} PRIVATE /external:env:INCLUDE
                                                    /external:W0)
    endif()

    if(DFTRACER_UTILS_WARNINGS_AS_ERRORS)
      target_compile_options(${TARGET_NAME} PRIVATE /WX)
    endif()
  else()
    # GCC and Clang warnings
    target_compile_options(
      ${TARGET_NAME}
      PRIVATE -Wall # Enable most warning messages
              -Wextra # Enable extra warning messages
              -Wpedantic # Issue warnings for code that is not ISO C++
              -Wcast-align # Warn about casts that increase alignment
                           # requirements
              -Wcast-qual # Warn about casts that discard qualifiers
              -Wconversion # Warn about type conversions that may alter values
              -Wdouble-promotion # Warn about promotions from float to double
              # -Wfloat-equal         # Disabled: causes issues with spdlog/fmt
              # library
              -Wformat=2 # Enable format string security warnings
              -Wimplicit-fallthrough # Warn about implicit fallthrough in switch
                                     # statements
              -Wmisleading-indentation # Warn about misleading indentation
              -Wmissing-declarations # Warn about missing function declarations
              -Wmissing-include-dirs # Warn about missing include directories
              $<$<COMPILE_LANGUAGE:CXX>:-Wnon-virtual-dtor> # C++ only: warn about non-virtual
                                                       # destructors
              -Wnull-dereference # Warn about null pointer dereferences
              $<$<COMPILE_LANGUAGE:CXX>:-Wno-old-style-cast> # C++ only: suppress old-style cast
                                                      # warnings
              $<$<COMPILE_LANGUAGE:CXX>:-Woverloaded-virtual> # C++ only: warn about overloaded
                                                       # virtual functions
              -Wredundant-decls # Warn about redundant declarations
              -Wshadow # Warn about variable shadowing
              -Wno-sign-conversion # Suppress warnings about sign conversions
              -Werror=switch # Fail on an enum switch that misses a case
              # -Wswitch-default        # Warn about switch statements without
              # default case -Wswitch-enum         # Disabled: causes issues
              # with spdlog/fmt library -Wundef                 # Warn about
              # undefined macros
              -Wuninitialized # Warn about uninitialized variables
              -Wunused # Warn about unused variables, functions, etc.
    )

    # GCC-specific warnings
    if("${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
      target_compile_options(
        ${TARGET_NAME}
        PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-Wctor-dtor-privacy> # C++ only: warn about
                                                       # inaccessible
                                                       # constructors/destructors
                -Wdisabled-optimization # Warn when optimizations are disabled
                -Wduplicated-branches # Warn about duplicated branches in
                                      # if-else statements
                -Wduplicated-cond # Warn about duplicated conditions in
                                  # if-else-if chains
                -Wlogical-op # Warn about suspicious logical operations
                # -Wnoexcept              # Warn about noexcept violations
                -Wrestrict # Warn about restrict violations
                $<$<COMPILE_LANGUAGE:CXX>:-Wstrict-null-sentinel> # C++ only: warn about
                                                        # non-literal null sentinels
                -Wno-maybe-uninitialized # Suppress warnings about
                                         # maybe-uninitialized variables
                -Wno-psabi # Silence the noisy aarch64 ABI note for by-value
                           # small aggregates (e.g. std::pair<double,double>);
                           # informational, not a bug
                # -Wuseless-cast          # Warn about useless casts
      )

      # GCC 12+ has false-positive -Wrestrict in libstdc++ char_traits (string
      # concat inlining). Disable for affected versions.
      if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "12")
        target_compile_options(${TARGET_NAME} PRIVATE -Wno-restrict)
      endif()

      # GCC reports -Wnull-dereference from inlined libstdc++ code with no
      # pointer of ours involved: GCC 11 in the destructors and moves of
      # duql::compile_program, even for an empty Program, and GCC 12+ in
      # streambuf, exception_ptr, char_traits and vector copy/move. Clang keeps
      # the check.
      target_compile_options(${TARGET_NAME} PRIVATE -Wno-null-dereference)
      # GCC 12+ also has false-positive -Warray-bounds, -Wstringop-overflow and
      # -Wstringop-overread in the same libstdc++ code.
      if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "12")
        target_compile_options(
          ${TARGET_NAME} PRIVATE -Wno-array-bounds -Wno-stringop-overflow
                                 -Wno-stringop-overread)
      endif()
    endif()

    # Clang-specific warnings (includes AppleClang)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
      target_compile_options(
        ${TARGET_NAME}
        PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-Wmove> # C++ only: warn about move semantics issues
                $<$<COMPILE_LANGUAGE:CXX>:-Wrange-loop-analysis> # C++ only: warn about range-based for
                                                     # loop issues
                -Wstring-conversion # Warn about string conversion issues
                -Wthread-safety # Warn about thread safety issues
                -Wimplicit-int-float-conversion # Warn about implicit int to
                                                # float conversions
                -Wno-gnu-zero-variadic-macro-arguments # Disable GNU extension
                                                       # warning for
                                                       # ##__VA_ARGS__
                -Wshorten-64-to-32 # Warn about 64-bit to 32-bit conversions
      )
    endif()

    if(DFTRACER_UTILS_WARNINGS_AS_ERRORS)
      target_compile_options(${TARGET_NAME} PRIVATE -Werror)
    endif()
  endif()

  # No fused multiply-add: the light group-by cells and FieldStat compute the
  # same moments in the same order, and GCC on aarch64 would fuse one path and
  # not the other, so their bits would differ. MSVC never fuses by default.
  if(NOT MSVC)
    target_compile_options(${TARGET_NAME} PRIVATE -ffp-contract=off)
  elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    target_compile_options(${TARGET_NAME} PRIVATE /clang:-ffp-contract=off)
  endif()

  # Print message about warnings being enabled
  dftracer_utils_ok("Enabled comprehensive warnings for target: ${TARGET_NAME}")
endfunction()
