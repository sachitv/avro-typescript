/*
 * Reads and writes the cases of serialization_others.ts with Apache's library.
 * Each line of the input has words that are separated by a space:
 *
 *   values SCHEMA HEX...     reads each value, and writes it again
 *   file HEX CODEC           reads a file, and writes its values to another
 *
 * and each line of the output has the results as hex, or "!" and an error. As
 * words cannot have spaces or be empty, the schema is hex too, and "-" is a
 * value of no bytes.
 */
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include <unistd.h>

#include "Compiler.hh"
#include "DataFile.hh"
#include "Decoder.hh"
#include "Encoder.hh"
#include "Generic.hh"
#include "Stream.hh"
#include "ValidSchema.hh"

using Bytes = std::vector<uint8_t>;

static Bytes fromHex(const std::string &hex) {
    Bytes bytes;
    if (hex != "-") {
        for (size_t i = 0; i + 1 < hex.size(); i += 2) {
            bytes.push_back(std::stoi(hex.substr(i, 2), nullptr, 16));
        }
    }
    return bytes;
}

static std::string toHex(const Bytes &bytes) {
    static const char *digits = "0123456789abcdef";
    std::string hex;
    for (auto byte : bytes) {
        hex += digits[byte >> 4];
        hex += digits[byte & 15];
    }
    return hex.empty() ? "-" : hex;
}

/** An error as one word. */
static std::string toWord(const std::exception &error) {
    std::string text = std::string("!") + error.what();
    for (auto &c : text) {
        if (c == ' ' || c == '\n') {
            c = '_';
        }
    }
    return text.substr(0, 200);
}

static std::string copyValue(const avro::ValidSchema &schema, const Bytes &bytes) {
    auto input = avro::memoryInputStream(bytes.data(), bytes.size());
    auto decoder = avro::binaryDecoder();
    decoder->init(*input);
    avro::GenericDatum value(schema);
    avro::GenericReader::read(*decoder, value, schema);

    auto output = avro::memoryOutputStream();
    auto encoder = avro::binaryEncoder();
    encoder->init(*output);
    avro::GenericWriter::write(*encoder, value, schema);
    encoder->flush();
    return toHex(*avro::snapshot(*output));
}

/** A folder of its own for each file, as two of these programs can run at once. */
struct Folder {
    std::string path = (std::filesystem::temp_directory_path() / "avro-XXXXXX").string();
    Folder() {
        if (!mkdtemp(path.data())) {
            throw std::runtime_error("cannot make " + path);
        }
    }
    Folder(const Folder &) = delete;
    Folder &operator=(const Folder &) = delete;
    ~Folder() {
        std::error_code ignored;
        std::filesystem::remove_all(path, ignored);
    }
};

static std::string copyFile(const Bytes &bytes, const std::string &codecName) {
    const Folder folder;
    const auto from = folder.path + "/from.avro";
    const auto to = folder.path + "/to.avro";
    std::ofstream(from, std::ios::binary)
        .write(reinterpret_cast<const char *>(bytes.data()), bytes.size());
    auto codec = codecName == "deflate" ? avro::DEFLATE_CODEC : avro::NULL_CODEC;
    {
        avro::DataFileReader<avro::GenericDatum> reader(from.c_str());
        auto schema = reader.dataSchema();
        avro::DataFileWriter<avro::GenericDatum> writer(to.c_str(), schema, 100, codec);
        avro::GenericDatum value(schema);
        while (reader.read(value)) {
            writer.write(value);
            value = avro::GenericDatum(schema);
        }
        writer.close();
    }
    std::ifstream file(to, std::ios::binary);
    return toHex(Bytes(std::istreambuf_iterator<char>(file), {}));
}

int main() {
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream words(line);
        std::string action, first, word;
        words >> action >> first;
        try {
            if (action == "values") {
                auto text = fromHex(first);
                auto schema = avro::compileJsonSchemaFromMemory(text.data(), text.size());
                std::string separator;
                while (words >> word) {
                    std::string result;
                    try {
                        result = copyValue(schema, fromHex(word));
                    } catch (const std::exception &error) {
                        result = toWord(error);
                    }
                    std::cout << separator << result;
                    separator = " ";
                }
            } else {
                words >> word;
                std::cout << copyFile(fromHex(first), word);
            }
        } catch (const std::exception &error) {
            std::cout << toWord(error);
        }
        std::cout << std::endl;
    }
}
