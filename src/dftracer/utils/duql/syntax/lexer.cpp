// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/syntax/lexer.h>

namespace dftracer::utils::duql::syntax {

namespace {

bool name_start(char c) { return dstd::is_ascii_alpha(c) || c == '_'; }

bool name_char(char c) { return dstd::is_ascii_alnum(c) || c == '_'; }

bool digit(char c) { return dstd::is_ascii_digit(c); }

std::size_t letter_count(dstd::StringView s) {
    std::size_t n = 0;
    for (std::size_t i = 0; i < s.size();
         i += dstd::utf8_letter_size(s.substr(i)))
        ++n;
    return n;
}

constexpr dstd::StringView DURATION_UNITS[] = {"ns", "us", "ms", "s",
                                               "m",  "h",  "d"};

}  // namespace

duql::DuqlError make_error(dstd::StringView source, std::size_t offset,
                           std::size_t length, dstd::String message) {
    if (offset > source.size()) offset = source.size();
    std::size_t line = 1;
    std::size_t line_start = 0;
    for (std::size_t i = 0; i < offset; ++i)
        if (source[i] == '\n') {
            ++line;
            line_start = i + 1;
        }
    std::size_t line_end = source.find('\n', line_start);
    if (line_end == dstd::StringView::npos) line_end = source.size();
    const std::size_t column =
        letter_count(source.substr(line_start, offset - line_start));
    dstd::String indicator(column, ' ');
    indicator += '^';
    const std::size_t marked = letter_count(source.substr(offset, length));
    for (std::size_t i = 1; i < marked; ++i) indicator += '~';
    return duql::DuqlError{
        std::move(message), column,
        dstd::String(source.substr(line_start, line_end - line_start)),
        std::move(indicator), line};
}

dftracer::utils::dstd::Expected<dstd::Vector<Token>, duql::DuqlError> lex(
    dstd::StringView src) {
    dstd::Vector<Token> out;
    std::size_t pos = 0;
    bool adjacent = false;
    auto push = [&](Tok kind, std::size_t start, std::size_t len) {
        out.push_back({kind, src.substr(start, len), start, adjacent});
        pos = start + len;
        adjacent = true;
    };
    auto at = [&](std::size_t i) { return i < src.size() ? src[i] : '\0'; };

    while (true) {
        while (pos < src.size()) {
            if (::dftracer::utils::dstd::is_ascii_space(src[pos])) {
                ++pos;
                adjacent = false;
            } else if (src[pos] == '#') {
                while (pos < src.size() && src[pos] != '\n') ++pos;
                adjacent = false;
            } else {
                break;
            }
        }
        if (pos >= src.size()) break;
        const std::size_t start = pos;
        const char c = src[pos];
        const char n = at(pos + 1);

        if (c == '"' || c == '\'') {
            std::size_t i = pos + 1;
            while (i < src.size() && src[i] != c) i += src[i] == '\\' ? 2 : 1;
            if (i >= src.size())
                return dftracer::utils::dstd::Unexpected(
                    make_error(src, start, src.size() - start,
                               "Unterminated string literal"));
            out.push_back({Tok::String, src.substr(start + 1, i - start - 1),
                           start, adjacent});
            pos = i + 1;
            adjacent = true;
            continue;
        }
        if (c == '`') {
            const std::size_t close = src.find('`', pos + 1);
            if (close == dstd::StringView::npos || close == pos + 1)
                return dftracer::utils::dstd::Unexpected(make_error(
                    src, start, 1,
                    close == dstd::StringView::npos ? "Unterminated quoted key"
                                                    : "Empty quoted key"));
            out.push_back({Tok::Qname, src.substr(start + 1, close - start - 1),
                           start, adjacent});
            pos = close + 1;
            adjacent = true;
            continue;
        }
        if (digit(c)) {
            std::size_t i = pos;
            bool is_float = false;
            while (digit(at(i))) ++i;
            if (at(i) == '.' && digit(at(i + 1))) {
                is_float = true;
                ++i;
                while (digit(at(i))) ++i;
            }
            if ((at(i) == 'e' || at(i) == 'E') &&
                (digit(at(i + 1)) || ((at(i + 1) == '+' || at(i + 1) == '-') &&
                                      digit(at(i + 2))))) {
                is_float = true;
                i += 2;
                while (digit(at(i))) ++i;
            }
            std::size_t j = i;
            while (name_char(at(j))) ++j;
            if (j == i) {
                push(is_float ? Tok::Float : Tok::Int, start, i - start);
                continue;
            }
            const dstd::StringView suffix = src.substr(i, j - i);
            bool unit = false;
            for (auto u : DURATION_UNITS) unit |= suffix == u;
            if (!unit)
                return dftracer::utils::dstd::Unexpected(
                    make_error(src, start, j - start, "Invalid number"));
            push(Tok::Duration, start, j - start);
            continue;
        }
        if (name_start(c)) {
            std::size_t i = pos;
            while (name_char(at(i))) ++i;
            push(Tok::Name, start, i - start);
            continue;
        }
        if (c == '$' && name_start(n)) {
            std::size_t i = pos + 1;
            while (name_char(at(i))) ++i;
            out.push_back({Tok::Param, src.substr(start + 1, i - start - 1),
                           start, adjacent});
            pos = i;
            adjacent = true;
            continue;
        }

        switch (c) {
            case '=':
                if (n == '>') {
                    push(Tok::Fatarrow, start, 2);
                    continue;
                }
                push(n == '=' ? Tok::Eq : Tok::Assign, start, n == '=' ? 2 : 1);
                continue;
            case '!':
                if (n == '=') {
                    push(Tok::Ne, start, 2);
                    continue;
                }
                if (n == '~') {
                    const bool i = at(pos + 2) == '*';
                    push(i ? Tok::Niregex : Tok::Nregex, start, i ? 3 : 2);
                    continue;
                }
                break;
            case '<':
                push(n == '=' ? Tok::Le : Tok::Lt, start, n == '=' ? 2 : 1);
                continue;
            case '>':
                push(n == '=' ? Tok::Ge : Tok::Gt, start, n == '=' ? 2 : 1);
                continue;
            case '~':
                push(n == '*' ? Tok::Iregex : Tok::Regex, start,
                     n == '*' ? 2 : 1);
                continue;
            case '+':
                push(Tok::Plus, start, 1);
                continue;
            case '-':
                push(n == '>' ? Tok::Arrow : Tok::Minus, start,
                     n == '>' ? 2 : 1);
                continue;
            case '*':
                push(Tok::Star, start, 1);
                continue;
            case '/':
                push(n == '/' ? Tok::Slash2 : Tok::Slash, start,
                     n == '/' ? 2 : 1);
                continue;
            case '%':
                push(Tok::Percent, start, 1);
                continue;
            case '?':
                if (n == '?') {
                    push(Tok::Coalesce, start, 2);
                    continue;
                }
                break;
            case '.':
                push(n == '.' ? Tok::Dotdot : Tok::Dot, start,
                     n == '.' ? 2 : 1);
                continue;
            case '^':
                push(Tok::Caret, start, 1);
                continue;
            case '|':
                push(Tok::Pipe, start, 1);
                continue;
            case ',':
                push(Tok::Comma, start, 1);
                continue;
            case ';':
                push(Tok::Semi, start, 1);
                continue;
            case '(':
                push(Tok::Lparen, start, 1);
                continue;
            case ')':
                push(Tok::Rparen, start, 1);
                continue;
            case '[':
                push(Tok::Lbracket, start, 1);
                continue;
            case ']':
                push(Tok::Rbracket, start, 1);
                continue;
            case '{':
                push(Tok::Lbrace, start, 1);
                continue;
            case '}':
                push(Tok::Rbrace, start, 1);
                continue;
            default:
                break;
        }
        const std::size_t size = dstd::utf8_letter_size(src.substr(start));
        const auto byte = static_cast<unsigned char>(c);
        const dstd::String shown = size == 1 && byte >= 0x80
                                       ? dstd::fmt<"\\x{:02x}">(byte)
                                       : dstd::String(src.substr(start, size));
        return dftracer::utils::dstd::Unexpected(make_error(
            src, start, size, dstd::fmt<"Unexpected character '{}'">(shown)));
    }
    out.push_back({Tok::End, src.substr(src.size(), 0), src.size(), adjacent});
    return out;
}

}  // namespace dftracer::utils::duql::syntax
