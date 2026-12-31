# SPDX-License-Identifier: MIT
# Run in the source folder of Vectorscan as a patch step on Windows.

# Replaces `from`, which the file must hold, so that an upgrade cannot drop a
# change without a word.
function(replace file from to)
  file(READ "${file}" text)
  string(FIND "${text}" "${from}" at)
  if(at EQUAL -1)
    message(FATAL_ERROR "Vectorscan's ${file} no longer holds: ${from}")
  endif()
  string(REPLACE "${from}" "${to}" text "${text}")
  file(WRITE "${file}" "${text}")
endfunction()

set(bits src/util/arch/common/bitutils.h)
file(READ ${bits} text)
string(FIND "${text}" "clz64_impl_c(m)" at)
if(NOT at EQUAL -1)
  # A second run has nothing to do.
  return()
endif()

# These let cl compile the library, with the headers of vectorscan_cl.
replace(src/util/arch/x86/bitutils.h "offset = ctz64(val)"
        "offset = ctz64_impl(val)")

# A type with an alignment of its own keeps it in a packed struct with cl.
set(unaligned src/util/unaligned.h)
replace(${unaligned} "u64a u;" "unsigned long long u;")
replace(${unaligned} "#define PACKED__MAY_ALIAS "
        "#pragma pack(push, 1)\n#define PACKED__MAY_ALIAS ")
replace(${unaligned} "#undef PACKED__MAY_ALIAS\n"
        "#undef PACKED__MAY_ALIAS\n#pragma pack(pop)\n")

# In C, cl does not cast a vector, also not to its own type.
set(simd src/util/arch/x86/simd_utils.h)
replace(${simd} "(m128) _mm" "_mm")
replace(${simd} "(m256) _mm" "_mm")
replace(${simd} "(m128)(a)" "(a)")
replace(${simd} "(m128)(b)" "(b)")
replace(${simd} "(m128) (_mm_insert_epi32((m128) in, (m128) val, (m128) imm))"
        "_mm_insert_epi32((in), (val), (imm))")

replace(src/fdr/teddy.cpp "__attribute__((aligned(16)))" "ALIGN_ATTR(16)")

set(nfa src/nfa/nfa_internal.h)
replace(${nfa} "    ({  " "    (   ")
replace(${nfa} "for this engine!\"); " "for this engine!\"), ")
replace(${nfa} "0; /* return value, for places that need it */"
        "0  /* return value, for places that need it */")
replace(${nfa} "        NFA_ZOMBIE_NO; " "        NFA_ZOMBIE_NO  ")
replace(${nfa} "    })\n" "    )\n")

set(cpuid src/util/arch/x86/cpuid_inline.h)
replace(${cpuid} "    u32 a, d;\n"
        "#if defined(_MSC_VER) && !defined(__clang__)
    return _xgetbv(op);
#else
    u32 a, d;\n")
replace(${cpuid} "    return ((u64a)d << 32) + a;\n"
        "    return ((u64a)d << 32) + a;\n#endif\n")

# cl has no address of a label, so it goes back to the switch that is there.
set(run src/rose/program_runtime.c)
replace(${run} "#define PROGRAM_NEXT_INSTRUCTION  "
        "#if defined(_MSC_VER) && !defined(__clang__)
#define PROGRAM_NEXT_INSTRUCTION \\
    pc += ROUNDUP_N(sizeof(*ri), ROSE_INSTR_MIN_ALIGN); \\
    break; \\
    }
#define PROGRAM_NEXT_INSTRUCTION_JUMP continue;
#else
#define PROGRAM_NEXT_INSTRUCTION  ")
replace(${run} "hwlmcb_rv_t roseRunProgram(const struct RoseEngine *t,"
        "#endif\n\nhwlmcb_rv_t roseRunProgram(const struct RoseEngine *t,")
replace(${run} "    static const void *next_instr[] = {\n"
        "#if !defined(_MSC_VER) || defined(__clang__)
    static const void *next_instr[] = {\n")
replace(${run} "    };\n\n    for (;;) {\n" "    };\n#endif\n\n    for (;;) {\n")

# The switches of the compiler.
replace(cmake/cflags-generic.cmake "/W4 /WX" "/W1")
replace(cmake/cflags-generic.cmake
        " -Wno-deprecated-declarations -Wno-unused-parameter\")" "\")")
replace(CMakeLists.txt "\"-Wno-unused /J\"" "\"/J\"")
replace(CMakeLists.txt "# remove CMake's idea of optimisation"
        "if (CMAKE_C_COMPILER_ID STREQUAL \"MSVC\")
    set(ARCH_C_FLAGS \"\")
    set(ARCH_CXX_FLAGS \"\")
endif()

# remove CMake's idea of optimisation")

# A long has 32 bits on Windows. Without these two, a pattern could scan for
# ever on a processor with no BMI2. They come last, as a second run looks for
# them.
replace(${bits} "__builtin_popcountl (_m)" "popcount64(_m)")
replace(${bits} "__builtin_clzl (m)" "clz64_impl_c(m)")
