make protos

cd build

cmake ..

cmake --build . -j$(nproc)