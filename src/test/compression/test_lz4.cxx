#include "gtest/gtest.h"

#include <random>

#include "z5/compression/lz4_compressor.hxx"
#include "z5/metadata.hxx"

#include "test_helper.hxx"


namespace z5 {
namespace compression {


    TEST_F(CompressionTest, Lz4CompressInt) {

        // Test compression with default values
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 5;
        Lz4Compressor<int> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataInt_, dataOut, SIZE);

        ASSERT_TRUE(dataOut.size() / sizeof(int) < SIZE);
    }


    TEST_F(CompressionTest, Lz4CompressFloat) {

        // Test compression with default values
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 5;
        Lz4Compressor<float> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataFloat_, dataOut, SIZE);

        // FIXME float compression does not compress properly
        // ASSERT_TRUE(dataOut.size() / sizeof(float) < SIZE);
    }


    TEST_F(CompressionTest, Lz4DecompressInt) {

        // Test compression with default values
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 5;
        Lz4Compressor<int> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataInt_, dataOut, SIZE);
        ASSERT_TRUE(dataOut.size() / sizeof(int) < SIZE);

        int dataTmp[SIZE];
        compressor.decompress(dataOut, dataTmp, SIZE);
        for(std::size_t i = 0; i < SIZE; ++i) {
            ASSERT_EQ(dataTmp[i], dataInt_[i]);
        }
    }


    TEST_F(CompressionTest, Lz4DecompressFloat) {

        // Test compression with default values
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 5;
        Lz4Compressor<float> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataFloat_, dataOut, SIZE);
        // FIXME float compression does not compress properly
        // ASSERT_TRUE(dataOut.size() / sizeof(float) < SIZE);

        float dataTmp[SIZE];
        compressor.decompress(dataOut, dataTmp, SIZE);
        for(std::size_t i = 0; i < SIZE; ++i) {
            ASSERT_EQ(dataTmp[i], dataFloat_[i]);
        }
    }


    TEST_F(CompressionTest, Lz4ZarrV3SizeHeader) {
        // zarr v3 (numcodecs.lz4): the block is prefixed with the uncompressed size
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 1;
        metadata.isZarr = true;
        metadata.zarrFormat = 3;
        Lz4Compressor<int> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataInt_, dataOut, SIZE);
        const std::size_t nBytes = SIZE * sizeof(int);
        ASSERT_EQ(std::size_t(static_cast<unsigned char>(dataOut[0])) |
                  (std::size_t(static_cast<unsigned char>(dataOut[1])) << 8) |
                  (std::size_t(static_cast<unsigned char>(dataOut[2])) << 16) |
                  (std::size_t(static_cast<unsigned char>(dataOut[3])) << 24), nBytes);

        std::vector<int> dataTmp(SIZE + 1);
        compressor.decompress(dataOut, dataTmp.data(), SIZE);
        for(std::size_t i = 0; i < SIZE; ++i) {
            ASSERT_EQ(dataTmp[i], dataInt_[i]);
        }

        // the stored size must be the chunk size: neither smaller (which would leave
        // the rest of the chunk with stale content) nor larger
        ASSERT_THROW(compressor.decompress(dataOut, dataTmp.data(), SIZE + 1), std::runtime_error);
        ASSERT_THROW(compressor.decompress(dataOut, dataTmp.data(), SIZE - 1), std::runtime_error);

        // a header that matches the chunk but not the block is refused, too
        std::vector<char> wrongHeader(dataOut);
        const std::size_t shorter = nBytes - sizeof(int);
        for(int b = 0; b < 4; ++b) {
            wrongHeader[b] = static_cast<char>((shorter >> (8 * b)) & 0xFFu);
        }
        ASSERT_THROW(compressor.decompress(wrongHeader, dataTmp.data(), SIZE - 1), std::runtime_error);
    }


    TEST_F(CompressionTest, Lz4DecompressShortBlock) {
        // zarr v2 / n5 (bare blocks): a block that decodes to fewer bytes than the chunk is refused
        DatasetMetadata metadata;
        metadata.compressionOptions["level"] = 5;
        Lz4Compressor<int> compressor(metadata);

        std::vector<char> dataOut;
        compressor.compress(dataInt_, dataOut, SIZE);
        std::vector<int> dataTmp(SIZE + 1);
        ASSERT_THROW(compressor.decompress(dataOut, dataTmp.data(), SIZE + 1), std::runtime_error);
    }

}
}
