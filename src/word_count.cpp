#include "src/map_reduce.h"

#include <cstddef>
#include <sstream>
#include <string>
#include <string_view>

void map(std::string, std::string contents, const Emit& emit) {
    std::istringstream line(contents);
    std::string word;
    while (line >> word) {
        emit(word, "1");
    }
}

void reduce(std::string, const Next& next, const ReduceEmit& emit) {
    std::string_view value;
    std::size_t count = 0;
    while (next(value)) {
        ++count;
    }
    emit(std::to_string(count));
}

int main(int argc, char* argv[]) {
    return map_reduce::run(argc, argv, map, reduce);
}
