#pragma once

#include <bit>
#include <complex>
#include <cstdint>
#include <type_traits>

#include "z5/handle.hxx"
#include "z5/multiarray/array_util.hxx"
#include "z5/util/vlen.hxx"

namespace z5 {
namespace util {


    // Element order of a chunk buffer handed to a dataset's chunk IO. ``logical``
    // is the C-order chunk (the public readChunk / writeChunk contract);
    // ``stored`` skips the ``transpose`` codec and holds the elements in the order
    // they are stored, for callers that address the buffer through
    // Dataset::chunkBufferStrides() -- the sub-array paths, which then permute
    // while copying to / from the request instead of in a separate pass.
    enum class ChunkOrder {logical, stored};


    // element strides that address a C-order buffer of the transposed shape
    // (``shape.transpose(order)``) by coordinates of `shape`; C-order strides of
    // `shape` for the identity (empty `order`)
    inline types::ShapeType transposedStrides(const types::ShapeType & shape,
                                              const std::vector<std::size_t> & order) {
        if(order.empty()) {
            return multiarray::cOrderStrides(shape);
        }
        types::ShapeType storedShape(order.size());
        for(std::size_t i = 0; i < order.size(); ++i) {
            storedShape[i] = shape[order[i]];
        }
        const auto cStrides = multiarray::cOrderStrides(storedShape);
        types::ShapeType strides(order.size());
        for(std::size_t i = 0; i < order.size(); ++i) {
            strides[order[i]] = cStrides[i];
        }
        return strides;
    }


    // The zarr v3 codec stages that act on array elements rather than bytes: the
    // ``transpose`` array-to-array codec and the ``endian`` of the ``bytes`` codec.
    // Encoding maps a C-order chunk of the logical chunk shape to the element
    // sequence handed to the compressor; decoding inverts it. Default-constructed
    // it is the identity (zarr v2, n5, little-endian v3 without transpose).
    struct ArrayCodecs {
        // stored elements are big-endian
        bool reverseBytes = false;
        // transpose permutation with numpy ``transpose`` semantics: the stored chunk
        // is ``chunk.transpose(order)`` in C order; empty == identity
        std::vector<std::size_t> order;
        // logical (decoded) chunk shape; only used when transposing
        types::ShapeType chunkShape;
        // std::string elements: 0 for variable-length items (the vlen
        // framing), else the byte size of every raw item, stored back to back
        std::size_t fixedItemSize = 0;

        inline bool isIdentity() const {return !reverseBytes && order.empty();}

        // element strides that address the stored (transposed, C-order) buffer by
        // logical chunk coordinates
        inline types::ShapeType storedStrides() const {
            return transposedStrides(chunkShape, order);
        }

        // the codecs for a buffer that already holds the stored element order
        // (ChunkOrder::stored): everything but the transpose
        inline ArrayCodecs withoutTranspose() const {
            ArrayCodecs codecs = *this;
            codecs.order.clear();
            return codecs;
        }

        inline void checkSize(const std::size_t n) const {
            const std::size_t expected = std::accumulate(chunkShape.begin(), chunkShape.end(),
                                                         std::size_t(1), std::multiplies<std::size_t>());
            if(n != expected) {
                throw std::runtime_error("z5: transposed chunk does not have the full chunk size");
            }
        }
    };


    // reverse the byte order of `n` elements for a big-endian ``bytes`` codec,
    // which swaps each part of a complex number on its own
    template<class T>
    inline void reverseElementBytes(T * data, const std::size_t n) {
        if constexpr(isVlenElement<T>) {
            // strings and raw elements have no byte order (MixinTyped never
            // sets reverseBytes for them)
            throw std::logic_error("z5: byte order of string elements");
        } else if constexpr(types::isComplexType<T>) {
            using U = typename T::value_type;
            // std::complex<U> is laid out as U[2]
            U * parts = reinterpret_cast<U *>(data);
            util::reverseEndiannessInplace<U>(parts, parts + 2 * n);
        } else {
            util::reverseEndiannessInplace<T>(data, data + n);
        }
    }


    // encode `n` logical chunk elements to the stored element order. Returns
    // `dataIn` for the identity, else `tmp` holding the encoded elements.
    template<class T>
    inline const T * encodeElements(const T * dataIn, const std::size_t n,
                                    const ArrayCodecs & codecs, std::vector<T> & tmp) {
        if(codecs.isIdentity()) {
            return dataIn;
        }
        if(!codecs.order.empty()) {
            codecs.checkSize(n);
            tmp.resize(n);
            multiarray::copyView(multiarray::makeView(dataIn, codecs.chunkShape),
                                 multiarray::ArrayView<T>(tmp.data(), codecs.chunkShape,
                                                          codecs.storedStrides()));
        } else {
            tmp.assign(dataIn, dataIn + n);
        }
        if(codecs.reverseBytes && sizeof(T) > 1) {
            reverseElementBytes(tmp.data(), n);
        }
        return tmp.data();
    }


    // decode `n` stored elements in place to the logical C-order chunk
    template<class T>
    inline void decodeElements(T * data, const std::size_t n, const ArrayCodecs & codecs) {
        if(codecs.reverseBytes && sizeof(T) > 1) {
            reverseElementBytes(data, n);
        }
        if(!codecs.order.empty()) {
            codecs.checkSize(n);
            const std::vector<T> stored(data, data + n);
            multiarray::copyView(multiarray::ConstArrayView<T>(stored.data(), codecs.chunkShape,
                                                               codecs.storedStrides()),
                                 multiarray::makeView(data, codecs.chunkShape));
        }
    }


    // the bytes of `n` raw items of `itemSize` bytes each, back to back
    inline void encodeFixed(const std::string * items, const std::size_t n, const std::size_t itemSize,
                            std::vector<char> & out) {
        out.resize(n * itemSize);
        for(std::size_t i = 0; i < n; ++i) {
            if(items[i].size() != itemSize) {
                throw std::runtime_error("z5: raw element has " + std::to_string(items[i].size()) +
                                         " bytes, expected " + std::to_string(itemSize));
            }
            std::copy(items[i].begin(), items[i].end(), out.begin() + i * itemSize);
        }
    }

    inline void decodeFixed(const char * in, const std::size_t n, const std::size_t itemSize, std::string * items) {
        for(std::size_t i = 0; i < n; ++i) {
            items[i].assign(in + i * itemSize, itemSize);
        }
    }


    template<class T, class COMPRESSOR>
    inline void compress(const T * dataIn, const std::size_t dataSize, std::vector<char> & buffer,
                         const COMPRESSOR & compressor, const std::size_t fixedItemSize=0) {
        if constexpr(isVlenElement<T>) {
            // variable-length items: frame them as one byte stream (raw items:
            // their bytes back to back), then compress it
            std::vector<char> encoded;
            if(fixedItemSize) {
                encodeFixed(dataIn, dataSize, fixedItemSize, encoded);
            } else {
                encodeVlen(dataIn, dataSize, encoded);
            }
            if(compressor->isRaw()) {
                buffer.swap(encoded);
            } else {
                compressor->compress(encoded.data(), buffer, encoded.size());
            }
        } else if(compressor->isRaw()) {
            // raw compression (no compression and no codec chain): bypass the
            // compression step but copy the data
            buffer.resize(dataSize * sizeof(T));
            memcpy(&buffer[0], dataIn, dataSize * sizeof(T));
        } else {
            compressor->compress(dataIn, buffer, dataSize);
        }
    }


    inline void write_n5_header(std::vector<char> & buffer, const types::ShapeType & shape,
                                const bool isVarlen, const uint32_t varlen) {

        const unsigned ndim = shape.size();
        buffer.resize((ndim + 1) * 4);

        // write the mode
        // 2 bytes | sum 2
        uint16_t mode = isVarlen;
        util::reverseEndiannessInplace(mode);
        memcpy(&buffer[0], &mode, 2);

        // write the number of dimensions
        // 2 bytes | sum 4
        uint16_t nDimsOut = shape.size();
        util::reverseEndiannessInplace(nDimsOut);
        memcpy(&buffer[2], &nDimsOut, 2);

        // write the shape
        // ndim * 4 bytes | (ndim + 1) * 4

        // inverse endianness and dimension
        std::vector<uint32_t> shapeOut(shape.begin(), shape.end());
        util::reverseEndiannessInplace<uint32_t>(shapeOut.begin(), shapeOut.end());

        // N5-Axis order: we need to reverse the chunk shape written to the header
        std::reverse(shapeOut.begin(), shapeOut.end());
        // write chunk shape to header
        for(int d = 0; d < ndim; ++d) {
            memcpy(&buffer[(1 + d) * 4], &shapeOut[d], 4);
        }

        // need to write the actual size if we allow for varlength mode
        if(isVarlen) {
            const std::size_t buf_size = buffer.size();
            buffer.resize(buf_size + 4);
            uint32_t varlenOut = varlen;
            util::reverseEndiannessInplace<uint32_t>(varlenOut);
            memcpy(&buffer[buf_size], &varlenOut, 4);
        }
    }


    template<class T, class COMPRESSOR>
    inline void data_to_n5_format(const void * dataIn, const std::size_t dataSize,
                                  const types::ShapeType & shape, std::vector<char> & buffer,
                                  const COMPRESSOR & compressor, const bool isVarlen) {

        // write the n5 header
        write_n5_header(buffer, shape, isVarlen, dataSize);
        std::vector<char> compressed;

        // reverse the endianness if necessary
        if(sizeof(T) > 1 && !isVlenElement<T>) {
            // copy the data and reverse endianness
            std::vector<T> dataTmp(static_cast<const T*>(dataIn),
                                   static_cast<const T*>(dataIn) + dataSize);
            util::reverseEndiannessInplace<T>(dataTmp.begin(), dataTmp.end());

            // compress the data
            compress(&dataTmp[0], dataSize, compressed, compressor);

        } else {
            compress((const T *) dataIn, dataSize, compressed, compressor);
        }

        // append compressed to the buffer
        buffer.reserve(buffer.size() + compressed.size());
        buffer.insert(buffer.end(), compressed.begin(), compressed.end());
    }


    // True if an element is stored as the fill value. float and double
    // elements (also as parts of a complex element) are compared by their
    // bits, as float16 elements are, which are uint16_t bits: -0.0 is not the
    // fill value 0.0, and a NaN is the fill value if it has the bits of the
    // NaN fill value. A chunk of fill values is not written and reads back as
    // the fill value, so a comparison by value would lose the sign of -0.0.
    template<class T>
    inline bool isFillElement(const T & value, const T & fillValue) {
        if constexpr(std::is_same_v<T, float>) {
            return std::bit_cast<uint32_t>(value) == std::bit_cast<uint32_t>(fillValue);
        } else if constexpr(std::is_same_v<T, double>) {
            return std::bit_cast<uint64_t>(value) == std::bit_cast<uint64_t>(fillValue);
        } else {
            // a long double has padding bits and is compared by value
            return value == fillValue;
        }
    }

    template<class T>
    inline bool isFillElement(const std::complex<T> & value, const std::complex<T> & fillValue) {
        return isFillElement(value.real(), fillValue.real()) && isFillElement(value.imag(), fillValue.imag());
    }


    template<class CHUNK, class T, class COMPRESSOR>
    inline bool data_to_buffer(const z5::handle::Chunk<CHUNK> & chunk,
                               const void * dataIn,
                               std::vector<char> & buffer,
                               const COMPRESSOR & compressor,
                               const T & fillValue,
                               const bool isVarlen=false,
                               const std::size_t varSize=0,
                               const ArrayCodecs & arrayCodecs=ArrayCodecs()) {
        const bool isZarr = chunk.isZarr();
        if(isVarlen && isZarr) {
            throw std::runtime_error("Varlen chunks are not supported in zarr.");
        }

        // get the chunk size and the data size (can be different iif varlen)
        const std::size_t chunkSize = isZarr ? chunk.defaultSize() : chunk.size();
        const std::size_t dataSize = isVarlen ? varSize : chunkSize;
        const auto & chunk_shape = isZarr ? chunk.defaultShape() : chunk.shape();

        // check if the chunk is empty (i.e. all fillvalue) and if so don't write it
        // this does not apply if we have a varlen dataset for which the fillvalue is not defined
        if(!isVarlen) {
            // by reference: the elements can be strings
            const bool isEmpty = std::all_of(static_cast<const T*>(dataIn),
                                             static_cast<const T*>(dataIn) + chunkSize,
                                             [&fillValue](const T & val){return isFillElement(val, fillValue);});
            // return false if the chunk is empty
            if(isEmpty) {
                return false;
            }
        }
        else if(isVarlen && varSize == 0) {
            return false;
        }

        // for zarr format, we only need to compress the data (after the zarr v3
        // element codecs: transpose / big-endian ``bytes``).
        // for n5, we need to also reverse the endianness and add the header
        if(isZarr) {
            std::vector<T> dataTmp;
            const T * encoded = encodeElements(static_cast<const T*>(dataIn), dataSize,
                                               arrayCodecs, dataTmp);
            compress(encoded, dataSize, buffer, compressor, arrayCodecs.fixedItemSize);
        } else {
            data_to_n5_format<T>(dataIn, dataSize,
                                 chunk_shape, buffer,
                                 compressor, isVarlen);
        }
        return true;
    }


    // `arrayCodecs` decodes the zarr v3 element codecs (transpose / big-endian
    // ``bytes``) after decompression; n5 callers swap the byte order themselves.
    // decode a chunk of `data_size` variable-length items: decompress to a byte
    // stream of unknown length, then split it with the vlen framing
    template<class COMPRESSOR>
    inline void decompressVlen(const char * buffer, const std::size_t nBytes, std::string * dataOut,
                               const std::size_t data_size, const COMPRESSOR & compressor) {
        if(compressor->isRaw()) {
            decodeVlen(buffer, nBytes, dataOut, data_size);
            return;
        }
        std::vector<char> bytes;
        compressor->decompressBytes(buffer, nBytes, bytes);
        decodeVlen(bytes.data(), bytes.size(), dataOut, data_size);
    }

    template<class T, class COMPRESSOR>
    inline void decompress(const char * buffer, const std::size_t nBytes, void * dataOut,
                           const std::size_t data_size, const COMPRESSOR & compressor,
                           const ArrayCodecs & arrayCodecs=ArrayCodecs()) {
        if constexpr(isVlenElement<T>) {
            std::string * items = static_cast<std::string *>(dataOut);
            if(arrayCodecs.fixedItemSize) {
                // raw items: a known number of bytes; they may be transposed
                const std::size_t expected = data_size * arrayCodecs.fixedItemSize;
                if(compressor->isRaw()) {
                    if(nBytes != expected) {
                        throw std::runtime_error("z5: raw chunk does not have the expected size");
                    }
                    decodeFixed(buffer, data_size, arrayCodecs.fixedItemSize, items);
                } else {
                    std::vector<char> bytes(expected);
                    compressor->decompress(buffer, nBytes, bytes.data(), expected);
                    decodeFixed(bytes.data(), data_size, arrayCodecs.fixedItemSize, items);
                }
                decodeElements(items, data_size, arrayCodecs);
            } else {
                // variable-length items have no element codecs (no transpose, no byte order)
                decompressVlen(buffer, nBytes, items, data_size, compressor);
            }
        } else {
            // we don't need to decompress for raw compression
            if(compressor->isRaw()) {
                // bound the copy by the output capacity: a corrupt chunk (or corrupt shard
                // slot length) must not overflow the caller's buffer
                if(nBytes > data_size * sizeof(T)) {
                    throw std::runtime_error("z5: raw chunk is larger than the expected chunk size");
                }
                // mem-copy the binary data that was read to typed out data
                memcpy((T*) dataOut, buffer, nBytes);
            } else {
                compressor->decompress(buffer, nBytes, static_cast<T*>(dataOut), data_size);
            }
            decodeElements(static_cast<T*>(dataOut), data_size, arrayCodecs);
        }
    }

    // convenience overload for a full buffer (forwards to the pointer form)
    template<class T, class COMPRESSOR>
    inline void decompress(const std::vector<char> & buffer, void * dataOut,
                           const std::size_t data_size, const COMPRESSOR & compressor,
                           const ArrayCodecs & arrayCodecs=ArrayCodecs()) {
        decompress<T>(buffer.data(), buffer.size(), dataOut, data_size, compressor, arrayCodecs);
    }

    // Parse the n5 chunk header at the start of `buffer`. Returns true for varlen
    // chunks, sets `data_size` to the number of elements in the payload and
    // `header_length` to the header's byte length -- the payload starts at
    // buffer.data() + header_length (the header is NOT removed from the buffer,
    // which would memmove the whole compressed payload).
    inline bool read_n5_header(const std::vector<char> & buffer,
                               std::size_t & data_size,
                               std::size_t & header_length) {
        // every read below is validated against the buffer size first: a truncated
        // or corrupt chunk file must produce a clean error, not out-of-bounds reads
        if(buffer.size() < 4) {
            throw std::runtime_error("z5: invalid n5 chunk: truncated header");
        }

        // read the mode
        uint16_t mode;
        memcpy(&mode, &buffer[0], 2);
        util::reverseEndiannessInplace(mode);

        // read the number of dimensions
        uint16_t ndim;
        memcpy(&ndim, &buffer[2], 2);
        util::reverseEndiannessInplace(ndim);

        const bool is_varlen = mode == 1;
        const std::size_t fullHeaderLen = (ndim + 1) * 4 + (is_varlen ? 4 : 0);
        if(buffer.size() < fullHeaderLen) {
            throw std::runtime_error("z5: invalid n5 chunk: truncated header");
        }

        // read temporary shape with uint32 entries
        std::vector<uint32_t> shape(ndim);
        for(int d = 0; d < ndim; ++d) {
            memcpy(&shape[d], &buffer[(d + 1) * 4], 4);
        }
        util::reverseEndiannessInplace<uint32_t>(shape.begin(), shape.end());

        // // N5-Axis order: we need to reverse the chunk shape read from the header
        std::reverse(shape.begin(), shape.end());

        std::size_t headerlen = (ndim + 1) * 4;

        // read the varlength if the chunk is in varlength mode
        if(is_varlen) {
            uint32_t varlength;
            memcpy(&varlength, &buffer[headerlen], 4);
            util::reverseEndiannessInplace(varlength);
            data_size = varlength;
            headerlen += 4;
        } else {
            data_size = std::accumulate(shape.begin(), shape.end(),
                                        std::size_t(1), std::multiplies<std::size_t>());
        }

        header_length = headerlen;
        return is_varlen;
    }


    template<class T, class CHUNK, class COMPRESSOR>
    inline bool buffer_to_data(const z5::handle::Chunk<CHUNK> & chunk,
                               const std::vector<char> & buffer,
                               void * dataOut,
                               const COMPRESSOR & compressor,
                               const ArrayCodecs & arrayCodecs=ArrayCodecs()) {

        const bool is_zarr = chunk.isZarr();
        std::size_t chunk_size = chunk.defaultSize();
        std::size_t header_length = 0;
        bool is_varlen = false;

        if(!is_zarr) {
            is_varlen = read_n5_header(buffer, chunk_size, header_length);
        }

        // decode straight past the header (no copy / memmove of the payload)
        // (zarr v3 element codecs are undone by decompress)
        decompress<T>(buffer.data() + header_length, buffer.size() - header_length,
                      dataOut, chunk_size, compressor,
                      is_zarr ? arrayCodecs : ArrayCodecs());

        // reverse the endianness for N5 data (unless datatype is byte)
        if(!is_zarr && sizeof(T) > 1 && !isVlenElement<T>) {
            util::reverseEndiannessInplace<T>(static_cast<T*>(dataOut),
                                              static_cast<T*>(dataOut) + chunk_size);
        }
        return is_varlen;
    }


}
}
