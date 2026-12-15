## Using z5 as a C++ library

z5py is a thin binding around **z5**, a header-only C++20 library. If you work in
C++ you can use z5 directly; this page is a high-level summary — see the headers
under [`include/z5/`](https://github.com/constantinpape/z5/tree/main/include/z5)
for the full API.

### Integrating z5

z5 is header-only: add `include/` to your include path and `#include` the
headers you need. You have to *link* against the compression codecs you
actually use (blosc, zlib, bzip2, xz, lz4, zstd) and against
[nlohmann_json](https://github.com/nlohmann/json) for metadata handling. A C++20
compiler is required.

### Backends and the factory

The entry points are the factory functions in
[`z5/factory.hxx`](https://github.com/constantinpape/z5/blob/main/include/z5/factory.hxx)
— `createFile`, `createDataset`, `openDataset`, … . The backend (filesystem, S3,
…) is selected by the *handle type* you pass: `z5::filesystem::handle::File` for
local storage, `z5::s3::handle::File` for AWS S3.

### Reading and writing data

z5 is meant to be used with an in-memory multiarray that owns the data. Data is
passed in and out through a lightweight, non-owning strided view —
`z5::multiarray::ArrayView` / `ConstArrayView` (a data pointer plus shape and
element strides, compatible with numpy arrays) — using `readSubarray` /
`writeSubarray` from
[`z5/multiarray/array_access.hxx`](https://github.com/constantinpape/z5/blob/main/include/z5/multiarray/array_access.hxx).
To interface with another array type, wrap its buffer in an `ArrayView`.

### Example

```cpp
#include "z5/factory.hxx"
#include "z5/filesystem/handle.hxx"
#include "z5/multiarray/array_access.hxx"
#include "z5/attributes.hxx"

int main() {
    // handle to a File on the filesystem (use z5::s3::handle::File for S3)
    z5::filesystem::handle::File f("data.zr");

    // create the container in zarr format
    z5::createFile(f, true);

    // create a dataset
    std::vector<size_t> shape = {1000, 1000, 1000};
    std::vector<size_t> chunks = {100, 100, 100};
    auto ds = z5::createDataset(f, "data", "float32", shape, chunks);

    // write a region: wrap a C-contiguous buffer in a (non-owning) strided view
    z5::types::ShapeType offset = {50, 100, 150};
    z5::types::ShapeType roiShape = {150, 200, 100};
    std::vector<float> buffer(150 * 200 * 100, 42.0f);
    z5::multiarray::ConstArrayView<float> in(
        buffer.data(), roiShape, z5::multiarray::cOrderStrides(roiShape));
    z5::multiarray::writeSubarray<float>(ds, in, offset.begin());

    // read a region (never-written values come back as the fill-value)
    std::vector<float> out(150 * 200 * 100);
    z5::multiarray::ArrayView<float> view(
        out.data(), roiShape, z5::multiarray::cOrderStrides(roiShape));
    z5::multiarray::readSubarray<float>(ds, view, offset.begin());

    // read / write json attributes
    const auto dsHandle = z5::filesystem::handle::Dataset(f, "data");
    nlohmann::json attrs;
    attrs["pi"] = 3.141593;
    z5::writeAttributes(dsHandle, attrs);

    return 0;
}
```

### The bool and float16 data types

z5 has no C++ element type for the zarr data types `bool` and `float16`. A
dataset of these data types uses another element type of the same size:

| Data type | Element type | Element value |
|-----------|--------------|---------------|
| `bool`    | `uint8_t`    | 0 (false) or 1 (true) |
| `float16` | `uint16_t`   | the bits of the IEEE 754 half-precision value |

Read and write these datasets with views of the element type. The IO functions
accept the same views for a `float16` dataset and a `uint16` dataset (and for a
`bool` dataset and a `uint8` dataset). Use `Dataset::getDtype()` to tell them
apart: it returns `types::float16` or `types::boolean`.

z5 does not convert `float16` elements. `readSubarray`, `writeSubarray` and
`writeScalar` copy the bits. Thus the `uint16_t` value 1 is not the number 1.0:
it is the bits `0x0001`, the smallest half-precision value above zero. Convert
between numbers and bits with `types::doubleToFloat16` and
`types::float16ToDouble` from
[`z5/types/float16.hxx`](https://github.com/constantinpape/z5/blob/main/include/z5/types/float16.hxx).
`doubleToFloat16` rounds to the nearest half-precision value (ties to even, as
numpy does). A value out of range becomes infinity.

The fill value is the exception: give `DatasetOptions::fillValue` as a number.
`Dataset::getFillValue` returns the element, thus the bits for `float16`.

```cpp
#include <algorithm>

#include "z5/factory.hxx"
#include "z5/filesystem/handle.hxx"
#include "z5/multiarray/array_access.hxx"
#include "z5/multiarray/broadcast.hxx"
#include "z5/types/float16.hxx"

int main() {
    z5::filesystem::handle::File f("data.zr");
    z5::createFile(f, true);

    // float16 is only available in zarr
    z5::DatasetOptions options;
    options.fillValue = -2.5;  // a number, not bits
    z5::types::ShapeType shape = {100};
    z5::types::ShapeType chunks = {10};
    auto ds = z5::createDataset(f, "half", "float16", shape, chunks, options);

    // write: convert the numbers to half-precision bits
    const std::vector<double> values = {1.0, 0.1, -3.5};
    std::vector<uint16_t> bits(values.size());
    std::transform(values.begin(), values.end(), bits.begin(), z5::types::doubleToFloat16);
    z5::types::ShapeType offset = {20};
    z5::types::ShapeType roiShape = {3};
    z5::multiarray::ConstArrayView<uint16_t> in(
        bits.data(), roiShape, z5::multiarray::cOrderStrides(roiShape));
    z5::multiarray::writeSubarray<uint16_t>(ds, in, offset.begin());

    // write a scalar: convert it too
    z5::types::ShapeType scalarOffset = {50};
    z5::multiarray::writeScalar<uint16_t>(ds, scalarOffset.begin(), roiShape.begin(),
                                          z5::types::doubleToFloat16(0.5));

    // read: convert the bits to numbers
    std::vector<uint16_t> out(3);
    z5::multiarray::ArrayView<uint16_t> view(
        out.data(), roiShape, z5::multiarray::cOrderStrides(roiShape));
    z5::multiarray::readSubarray<uint16_t>(ds, view, offset.begin());
    const double first = z5::types::float16ToDouble(out[0]);  // 1.0

    return first == 1.0 ? 0 : 1;
}
```

### Notes

- Axis ordering differs between formats: n5 is column-major (x, y, z), z5 is
  row-major (z, y, x). This is handled internally, but n5 metadata (shape, chunk
  shape, chunk ids) is stored reversed relative to z5's in-memory order.
- The zarr format support here is little-endian and C-order only.
- In zarr v3, only the `"gzip"`, `"zstd"` and `"blosc"` compressors are core
  codecs. `"zlib"`, `"bzip2"`, `"xz"` and `"lz4"` are written as zarr-python's
  `numcodecs.*` codecs, which are not in the zarr v3 spec: other implementations
  may not read these datasets. (z5py warns about this; the C++ API does not.)
- z5 rounds the fill value of a float dataset to the data type. For example,
  the fill value 0.1 of a `float32` dataset is 0.10000000149011612 in the
  metadata. A value out of range becomes infinity.
- z5 does not store a chunk in which all elements are the fill value. It
  compares float elements with the fill value by their bits. Thus a chunk of
  `-0.0` is stored when the fill value is `0.0`, and a chunk of the default NaN
  is not stored when the fill value is NaN.
- There is no thread / process synchronization: writing to the same chunk
  concurrently is undefined behavior.
