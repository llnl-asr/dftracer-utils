// SPDX-License-Identifier: MIT
// list_exports <objects.txt> <out.def>
//
// Writes the module definition file that exports each function and variable of
// the object files that objects.txt names, one path per line. It leaves out
// what each user of a header compiles too: inline functions, implicit template
// instantiations, vtables and string constants. CMake's
// WINDOWS_EXPORT_ALL_SYMBOLS lists those as well, and with cl they pass the
// limit of 65535 names of a DLL.
#include <windows.h>

#include <cstddef>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <set>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

constexpr CLSID BIGOBJ_CLASS = {
    0xd1baa1c7,
    0xbaee,
    0x4ba9,
    {0xaf, 0x20, 0xfa, 0xf6, 0x6a, 0xa4, 0xdc, 0xb8}};

class ObjectFile {
   public:
    explicit ObjectFile(std::vector<char> bytes) : bytes_(std::move(bytes)) {}

    /// Adds the exports to `names`. False for a file that is no object file.
    bool collect(std::set<std::string>& names) const {
        const auto* big = at<ANON_OBJECT_HEADER_BIGOBJ>(0);
        if (big != nullptr && big->Sig1 == IMAGE_FILE_MACHINE_UNKNOWN &&
            big->Sig2 == 0xffff && big->Version >= 2) {
            // Another file of this form, such as one of cl /GL.
            if (std::memcmp(&big->ClassID, &BIGOBJ_CLASS, sizeof(CLSID)) != 0)
                return false;
            return collect<IMAGE_SYMBOL_EX>(
                names, sizeof(*big), big->NumberOfSections,
                big->PointerToSymbolTable, big->NumberOfSymbols);
        }
        const auto* plain = at<IMAGE_FILE_HEADER>(0);
        if (plain == nullptr || (plain->Machine != IMAGE_FILE_MACHINE_AMD64 &&
                                 plain->Machine != IMAGE_FILE_MACHINE_ARM64))
            return false;
        return collect<IMAGE_SYMBOL>(
            names, sizeof(*plain) + plain->SizeOfOptionalHeader,
            plain->NumberOfSections, plain->PointerToSymbolTable,
            plain->NumberOfSymbols);
    }

   private:
    template <class T>
    const T* at(std::size_t offset) const {
        if (offset > bytes_.size() || bytes_.size() - offset < sizeof(T))
            return nullptr;
        return reinterpret_cast<const T*>(bytes_.data() + offset);
    }

    template <class Symbol>
    std::string name_of(const Symbol& symbol, std::size_t strings) const {
        if (symbol.N.Name.Short == 0) {
            const std::size_t start = strings + symbol.N.Name.Long;
            if (start >= bytes_.size()) return {};
            const char* text = bytes_.data() + start;
            return {text, strnlen(text, bytes_.size() - start)};
        }
        const auto* text = reinterpret_cast<const char*>(symbol.N.ShortName);
        return {text, strnlen(text, sizeof(symbol.N.ShortName))};
    }

    /// The number of the COMDAT rule of a section, 0 for a section without one.
    static BYTE rule_of(const IMAGE_AUX_SYMBOL_EX& aux) {
        return aux.Section.Selection;
    }
    static BYTE rule_of(const IMAGE_AUX_SYMBOL& aux) {
        return aux.Section.Selection;
    }

    template <class Symbol>
    bool collect(std::set<std::string>& names, std::size_t sections,
                 std::size_t section_count, std::size_t symbols,
                 std::size_t symbol_count) const {
        // Both kinds of symbol table end in the bytes of the last field, with
        // no padding.
        using Aux = std::conditional_t<std::is_same_v<Symbol, IMAGE_SYMBOL_EX>,
                                       IMAGE_AUX_SYMBOL_EX, IMAGE_AUX_SYMBOL>;
        const std::size_t strings = symbols + symbol_count * sizeof(Symbol);
        std::vector<BYTE> rules(section_count + 1, 0);
        const auto each = [&](auto visit) {
            for (std::size_t i = 0; i < symbol_count; ++i) {
                const std::size_t offset = symbols + i * sizeof(Symbol);
                const auto* symbol = at<Symbol>(offset);
                if (symbol == nullptr) return false;
                const long section = symbol->SectionNumber;
                if (section > 0 &&
                    static_cast<std::size_t>(section) <= section_count)
                    visit(*symbol, static_cast<std::size_t>(section),
                          offset + sizeof(Symbol));
                i += symbol->NumberOfAuxSymbols;
            }
            return true;
        };
        // The first static symbol of a section holds its rule.
        if (!each([&](const Symbol& symbol, std::size_t section,
                      std::size_t next) {
                if (symbol.StorageClass != IMAGE_SYM_CLASS_STATIC ||
                    symbol.Type != 0 || symbol.Value != 0 ||
                    symbol.NumberOfAuxSymbols == 0 || rules[section] != 0)
                    return;
                if (const auto* aux = at<Aux>(next))
                    rules[section] = rule_of(*aux);
            }))
            return false;
        return each([&](const Symbol& symbol, std::size_t section,
                        std::size_t) {
            if (symbol.StorageClass != IMAGE_SYM_CLASS_EXTERNAL) return;
            const auto* header = at<IMAGE_SECTION_HEADER>(
                sections + (section - 1) * sizeof(IMAGE_SECTION_HEADER));
            if (header == nullptr) return;
            const bool is_comdat =
                (header->Characteristics & IMAGE_SCN_LNK_COMDAT) != 0;
            if (is_comdat && rules[section] != IMAGE_COMDAT_SELECT_NODUPLICATES)
                return;
            // No other module can use a thread-local variable.
            if (std::memcmp(header->Name, ".tls", 4) == 0) return;
            std::string name = name_of(symbol, strings);
            if (name.empty()) return;
            const bool is_code =
                (header->Characteristics & IMAGE_SCN_MEM_EXECUTE) != 0;
            names.insert(is_code ? std::move(name) : name + " DATA");
        });
    }

    std::vector<char> bytes_;
};

/// The bytes of a file, none when it cannot be read.
std::vector<char> read_file(const std::string& path) {
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    const std::streamoff size = file.tellg();
    if (size <= 0) return {};
    std::vector<char> bytes(static_cast<std::size_t>(size));
    file.seekg(0);
    if (!file.read(bytes.data(), size)) return {};
    return bytes;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 3) {
        std::fprintf(stderr, "usage: list_exports <objects.txt> <out.def>\n");
        return 2;
    }
    std::ifstream objects(argv[1]);
    std::set<std::string> names;
    for (std::string path; std::getline(objects, path);) {
        if (path.empty()) continue;
        if (!ObjectFile(read_file(path)).collect(names)) {
            std::fprintf(stderr, "list_exports: cannot read %s\n",
                         path.c_str());
            return 1;
        }
    }
    if (!objects.eof() || objects.bad()) {
        std::fprintf(stderr, "list_exports: cannot read %s\n", argv[1]);
        return 1;
    }
    std::ofstream out(argv[2], std::ios::binary);
    out << "EXPORTS\n";
    for (const std::string& name : names) out << name << '\n';
    out.close();
    if (!out || names.empty()) {
        std::fprintf(stderr, "list_exports: cannot write %s\n", argv[2]);
        return 1;
    }
    return 0;
}
