import json
import os
import unittest
import warnings
from shutil import rmtree
from abc import ABC

import numpy as np

from _v3_capability import (available_v3_compressors, format_ext,
                            open_root_file, requires_z5_v3)


class CompressionTestMixin(ABC):
    def setUp(self):
        self.shape = (500, 500)
        self.chunks = (100, 100)
        self.path = 'array.' + format_ext(self.data_format)
        self.root_file = open_root_file(self.path, self.data_format)

        self.dtypes = [
            'int8', 'int16', 'int32', 'int64',
            'uint8', 'uint16', 'uint32', 'uint64',
            'float32', 'float64'
        ]

    def tearDown(self):
        try:
            rmtree(self.path)
        except OSError:
            pass

    def check_array(self, result, expected, msg=None):
        self.assertEqual(result.shape, expected.shape, msg)
        self.assertTrue(np.allclose(result, expected), msg)

    def test_compression(self):
        from z5py.dataset import Dataset
        f = self.root_file
        if self.data_format == 'n5':
            compressions = Dataset.compressors_n5
        elif self.data_format == 'zarr_v3':
            compressions = available_v3_compressors()
        else:
            compressions = Dataset.compressors_zarr

        # iterate over the compression libraries
        for compression in compressions:
            for dtype in self.dtypes:

                ds_name = "ds_%s_%s" % (compression, dtype)
                # generate random data scaled to the range of the current datatype
                min_val, max_val = self.dtype_min_max(dtype)
                in_array = np.random.rand(*self.shape).astype(dtype)
                np.multiply(in_array, max_val, casting='unsafe')
                in_array += min_val

                # the compression lists above only contain compiled-in codecs, so
                # any error here is a real failure (the previous try/except around
                # this block swallowed genuine codec round-trip failures)
                ds = f.create_dataset(ds_name,
                                      data=in_array,
                                      chunks=self.chunks,
                                      compression=compression)
                out_array = ds[:]
                self.check_array(out_array, in_array,
                                 'failed for compression %s, dtype %s, format %s' % (compression,
                                                                                     dtype,
                                                                                     self.data_format))

    def test_compression_name(self):
        # ds.compression is the name the dataset was created with, also after re-opening,
        # and re-creating from it gives the same codec and metadata
        from z5py.dataset import Dataset
        f = self.root_file
        if self.data_format == 'n5':
            compressions = Dataset.compressors_n5
        elif self.data_format == 'zarr_v3':
            compressions = Dataset.compressors_zarr_v3
        else:
            compressions = Dataset.compressors_zarr
        meta_name = {'n5': 'attributes.json', 'zarr': '.zarray', 'zarr_v3': 'zarr.json'}[self.data_format]

        def _meta(name):
            with open(os.path.join(self.path, name, meta_name)) as fh:
                return json.load(fh)

        with warnings.catch_warnings():
            # the zarr v3 numcodecs.* compressors warn on creation
            warnings.simplefilter('ignore')
            for compression in compressions:
                ds = f.create_dataset(compression, shape=self.shape, chunks=self.chunks,
                                      dtype='int32', compression=compression)
                # zarr v2 'gzip' creates zlib-framed chunks (compressor id "zlib")
                expected = 'zlib' if self.data_format == 'zarr' and compression == 'gzip' else compression
                self.assertEqual(ds.compression, expected)
                ds = open_root_file(self.path, self.data_format, mode='r')[compression]
                self.assertEqual(ds.compression, expected)

                copy = f.create_dataset(compression + '_copy', shape=self.shape, chunks=self.chunks,
                                        dtype='int32', compression=ds.compression)
                self.assertEqual(copy.compression, expected)
                self.assertEqual(_meta(compression + '_copy'), _meta(compression), msg=compression)

    def dtype_min_max(self, dt):
        dtype = np.dtype(dt)
        if issubclass(dtype.type, np.integer):
            info = np.iinfo(dtype)
        else:
            info = np.finfo(dtype)
        return info.min + 1, info.max - 1

    def test_large_values_gzip(self):
        f = self.root_file
        if self.data_format == 'zarr_v3':
            compression = 'gzip'
        else:
            compression = 'zlib' if f.is_zarr else 'gzip'
        size = np.prod(self.shape)
        for dtype in self.dtypes:
            ds_name = "ds_%s" % dtype
            min_val, max_val = self.dtype_min_max(dtype)
            # FIXME this causes an overflow warning for float64
            in_array = np.linspace(min_val, max_val, size).astype('uint8')
            in_array = in_array.reshape(self.shape)
            np.random.shuffle(in_array)
            ds = f.create_dataset(ds_name,
                                  data=in_array,
                                  chunks=self.chunks,
                                  compression=compression)
            out_array = ds[:]
            self.check_array(out_array, in_array,
                             'gzip large values failed for, dtype %s, format %s' % (dtype,
                                                                                    self.data_format))

    # this fails for different minimal chunk sizes depending on the
    # zlib version. For now we skip this to not make unittest fail
    # when this version changes.
    @unittest.skip
    def test_small_chunks_gzip(self):
        f = self.root_file
        # 22 is the chunk-size at which gzip compression fails
        # (interestingly this is NOT the case for zlib encoding)
        shape = (22,)
        chunks = shape
        compression = 'zlib' if f.is_zarr else 'gzip'
        for dtype in self.dtypes:
            ds_name = "ds_%s" % dtype
            ds = f.create_dataset(ds_name, shape=shape, chunks=chunks,
                                  compression=compression, dtype=dtype)
            # generate random data scaled to the range of the current datatype
            min_val, max_val = self.dtype_min_max(dtype)
            in_array = np.random.rand(*shape).astype(dtype)
            np.multiply(in_array, max_val, casting='unsafe')
            in_array += min_val

            ds[:] = in_array
            out = ds[:]
            self.check_array(out, in_array,
                             'gzip small chunks failed for, dtype %s, format %s' % (dtype,
                                                                                    self.data_format))


class TestZarrCompression(CompressionTestMixin, unittest.TestCase):
    data_format = 'zarr'


@requires_z5_v3
class TestZarrV3Compression(CompressionTestMixin, unittest.TestCase):
    data_format = 'zarr_v3'


class TestN5Compression(CompressionTestMixin, unittest.TestCase):
    data_format = 'n5'


if __name__ == '__main__':
    unittest.main()
