#pragma once

#include "src/worker/functions.h"

namespace map_reduce {

// Call from main in every process. Workers use their own copies of the callbacks.
int run(int argc, char* argv[], MapFunction map, ReduceFunction reduce);

}  // namespace map_reduce
