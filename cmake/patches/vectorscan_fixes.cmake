# SPDX-License-Identifier: MIT
# Fixes for wrong answers of Vectorscan 5.4.12. Run in its source folder as a
# patch step.
function(replace_once file from to)
  file(READ ${file} text)
  string(FIND "${text}" "${to}" done)
  if(NOT done EQUAL -1)
    return()
  endif()
  string(FIND "${text}" "${from}" found)
  if(found EQUAL -1)
    message(FATAL_ERROR "vectorscan_fixes: ${file} has changed")
  endif()
  string(REPLACE "${from}" "${to}" text "${text}")
  file(WRITE ${file} "${text}")
endfunction()

# Not in 5.4.14 either (pull request 446). The double shufti, the search for a
# pair of byte classes, skips bytes that matter, on x86 and on ARM: `b\s*$`
# missed a value that ends in "b " and `A.*\S$` found one that ends in "\t\n".
# The single-byte searches take its place.
replace_once(src/nfa/accelcompile.cpp "if (outs1 < outs2 && outs1 <= 2) {"
             "if (false && outs1 < outs2 && outs1 <= 2) {")
replace_once(
  src/nfa/accel_dfa_build_strat.cpp
  "if (double_byte_ok(info) &&\n        shuftiBuildDoubleMasks("
  "if (false && double_byte_ok(info) &&\n        shuftiBuildDoubleMasks(")

# In 5.4.14 (pull request 425). With AVX512-VBMI a table was written to the
# wrong place, so `\p{L}\Q(\E.*` missed a long value that starts with "a(".
set(head "fill_in_succ_table_64_8(NFA *nfa, const dfa_info &info,
                             dstate_id_t sheng_end) {
    u8 *succ_table = reinterpret_cast<u8 *>(reinterpret_cast<char *>(nfa) + sizeof(NFA) + sizeof(")
replace_once(src/nfa/mcsheng_compile.cpp "${head}mcsheng));"
             "${head}mcsheng64));")

# In 5.4.13 (pull request 378). With AVX-512 the search for the end of a run of
# one byte skipped the last bytes.
replace_once(
  src/nfa/vermicelli_simd.cpp
  "vermicelliBlockNeg(data, chars, casemask, buf_end - S, buf_end - d)"
  "vermicelliBlockNeg(data, chars, casemask, buf_end - S, S)")

# In 5.4.13 (pull request 392). The search backward for a pair of bytes copied
# the whole value into 255 bytes of the stack.
replace_once(
  src/nfa/vermicelli_simd.cpp "snprintf(s, buf_end - buf + 1, \"%s\", buf);"
  "s[0] = '\\0';")

# In no release yet (pull request 448). The search backward for a byte class
# lost a match in fewer bytes than a vector holds when NUL is in the class, so
# over raw bytes a repeat of `[^\x00c...]` could run past a "c".
replace_once(
  src/nfa/truffle_simd.hpp
  "        if (buf_end - buf < S) {
          memcpy(&chars.u, buf, buf_end - buf);
        } else {
          chars = SuperVector<S>::loadu(buf);
        }
        rv = revBlock(wide_shuf_mask_lo_highclear, wide_shuf_mask_lo_highset, chars, buf);
        DEBUG_PRINTF(\"rv %p \\n\", rv);
        if (rv && rv < buf_end) return rv;"
  "        const u8 *base = buf;
        if (buf_end - buf < S) {
          base = buf_end - S;
          memcpy(&chars.u.u8[buf - base], buf, buf_end - buf);
        } else {
          chars = SuperVector<S>::loadu(buf);
        }
        rv = revBlock(wide_shuf_mask_lo_highclear, wide_shuf_mask_lo_highset, chars, base);
        DEBUG_PRINTF(\"rv %p \\n\", rv);
        if (rv && rv >= buf && rv < buf_end) return rv;")
