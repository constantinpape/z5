"""The :class:`Group` class: a node in a zarr / n5 container hierarchy.

A group corresponds to a directory on the filesystem (or a key prefix in cloud
storage) and behaves like a read-only :class:`collections.abc.Mapping` of its
children, plus methods to create sub-groups and datasets. :class:`z5py.File` is
the root group of a container.
"""
from collections.abc import Mapping

from . import _z5py
from .dataset import Dataset, _navigate
from .attribute_manager import AttributeManager


def _unpickle_group(file_obj, name):
    return _navigate(file_obj, name)


class Group(Mapping):
    """ Group inside of a z5py container.

    Corresponds to a directory on the filesystem or object in cloud storage.
    Supports python dict api.
    Should not be instantiated directly, but rather be created
    or opened via the `create_group`, `require_group` or `[]` operators
    of `z5py.Group` or `z5py.File`.
    """

    # the python / h5py file modes and the corresponding internal types
    # as far as I can tell there is no difference between 'w-' and 'x',
    # so for now they get mapped to the same internal type

    #: available modes for opening files. these correspond to the ``h5py`` file modes
    file_modes = {'a': _z5py.FileMode.a, 'r': _z5py.FileMode.r,
                  'r+': _z5py.FileMode.r_p, 'w': _z5py.FileMode.w,
                  'w-': _z5py.FileMode.w_m, 'x': _z5py.FileMode.w_m}

    def __init__(self, handle, handle_factory, parent, name, dimension_separator, zarr_format=2):
        self._handle = handle
        self._handle_factory = handle_factory
        self._attrs = AttributeManager(self._handle)
        self._parent = parent
        self._name = name
        self._dimension_separator = dimension_separator
        self._zarr_format = zarr_format

    def __reduce__(self):
        # pickle by re-opening from the (picklable) root file; see Dataset.__reduce__
        return (_unpickle_group, (self.file, self._name))

    #
    # Magic Methods, Attributes, Keys, Contains
    #

    def __iter__(self):
        keys = self._handle.keys()
        for name in keys:
            yield name

    def __len__(self):
        return len(self._handle.keys())

    def __contains__(self, name):
        return self._handle.has(name.lstrip('/'))

    def __delitem__(self, name):
        if not self._handle.mode().can_write():
            raise ValueError("Cannot call delete on file not opened with write permissions.")
        if name not in self:
            raise KeyError("%s does not exist" % name)
        if self.is_sub_group(name.lstrip('/')):
            handle = self._handle_factory(self._handle, name.lstrip('/'))
            handle.remove()
        else:
            _z5py.remove_dataset(self[name]._impl, 1)

    def __getitem__(self, name):
        """ Access group or dataset in the container.

        Fails if no dataset or group of the specified name exists.

        Args:
            name (str): name of group or dataset in container.

        Returns:
            ``Group`` or ``Dataset``.
        """
        if name not in self:
            raise KeyError("Key %s does not exist" % name)

        if self.is_sub_group(name.lstrip('/')):
            handle = self._handle_factory(self._handle, name.lstrip('/'))
            return Group(handle, self._handle_factory, self, self._name + '/' + name,
                         self._dimension_separator, self._zarr_format)
        else:
            return Dataset._open_dataset(self, name.lstrip('/'))

    @property
    def attrs(self):
        """ Access additional attributes.

        Returns:
            ``AttributeManager``.
        """
        return self._attrs

    @property
    def is_zarr(self):
        """ True if this group is part of a zarr container, False for n5.
        """
        return self._handle.is_zarr()

    @property
    def parent(self):
        """ The parent :class:`Group`. The root group (``File``) is its own parent.
        """
        return self._parent

    @property
    def name(self):
        """ The absolute path of this group within its container (e.g. ``/group/subgroup``).
        """
        return self._name

    @property
    def file(self):
        """ The root :class:`z5py.File` of the container this group belongs to.
        """
        # we find the file by going up the parents till we find
        # the root (which is it's own parent)
        parent = self.parent
        while parent is not parent.parent:
            parent = parent.parent
        return parent

    #
    # Group functionality
    #

    def is_sub_group(self, name):
        """ Check whether ``name`` is a sub-group (rather than a dataset) of this group.

        Args:
            name (str): name of the child to check.

        Returns:
            bool: True if ``name`` refers to a sub-group.
        """
        return self._handle.is_sub_group(name)

    def create_group(self, name):
        """ Create a new group.

        Create new (sub-)group of the group.
        Fails if a group of this name already exists.

        Args:
            name (str): name of the new group.

        Returns:
            ``Group``: group of the requested name.
        """
        if not self._handle.mode().can_write():
            raise ValueError("Cannot create group with read-only permissions.")
        if name in self:
            raise KeyError("An object with name %s already exists" % name)
        handle = _z5py.create_group(self._handle, name, self._zarr_format)
        return Group(handle, self._handle_factory, self, self._name + '/' + name,
                     self._dimension_separator, self._zarr_format)

    def require_group(self, name):
        """ Require group.

        Require that a group of the given name exists.
        The group will be created if it does not already exist.

        Args:
            name (str): name of the required group.

        Returns:
            ``Group``: group of the requested name.
        """
        if name in self:
            if not self.is_sub_group(name):
                raise TypeError("Incompatible object (Dataset) already exists")
            handle = self._handle_factory(self._handle, name)
        else:
            if not self._handle.mode().can_write():
                raise ValueError("Cannot create group with read-only permissions.")
            handle = _z5py.create_group(self._handle, name, self._zarr_format)
        return Group(handle, self._handle_factory, self, self._name + '/' + name,
                     self._dimension_separator, self._zarr_format)

    #
    # Dataset functionality
    #

    def create_dataset(self, name,
                       shape=None, dtype=None,
                       data=None, chunks=None,
                       compression=None, fillvalue=0,
                       n_threads=1, shards=None,
                       chunk_key_encoding='default',
                       dimension_names=None,
                       transpose_order=None,
                       crc32c=False,
                       **compression_options):
        """ Create a new dataset.

        Create a new dataset in the group. Syntax and behaviour similar to the
        corresponding ``h5py`` functionality.
        In contrast to ``h5py``, there is no option to store a dataset without chunking
        (if no chunks are given default values, suitable for the dimension of the dataset, will be used).
        Also, if a dataset is created with data and a dtype that is different
        from the data's is specified, the function throws a RuntimeError, instead
        of converting the data.

        Args:
            name (str): name of the new dataset.
            shape (tuple): shape of the new dataset. If no shape is given,
                the ``data`` argument must be given. (default: None).
            dtype (str or np.dtype): datatype of the new dataset. If no dtype is given,
                the ``data`` argument must be given. ``str`` (or numpy's StringDType, or
                object) makes a variable-length string dataset (zarr only), stored as
                zarr-python stores ``str`` arrays. ``bool``, ``float16``, ``complex64`` and
                ``complex128`` are zarr only too, and so are the raw types: numpy ``V<n>``
                (zarr-python's raw bytes) and ``'r<bits>'`` (zarr v3 raw bits, e.g. ``'r24'``),
                both read as ``V<n>`` (default: None).
            data (np.ndarray): data used to infer shape, dtype and fill the dataset
                upon creation (default: None).
            chunks (tuple): chunk sizes of the new dataset. If no chunks are given,
                a suitable default value for the number of dimensions will be used (default: None).
            compression (str): name of the compression library used to compress chunks.
                If no compression is given, the default for the current format is used (default: None).
                For zarr v3, ``'gzip'``, ``'zstd'`` and ``'blosc'`` are core codecs, while
                ``'zlib'``, ``'bzip2'``, ``'xz'`` and ``'lz4'`` are stored as the zarr-python
                ``numcodecs.*`` codecs: these are not in the zarr v3 spec, other implementations
                may not read them, and creating such a dataset emits a ``NonPortableCodecWarning``.
            fillvalue (scalar): value of elements in chunks that were never written,
                kept exactly in the dataset's dtype (only zarr) (default: 0). It is not
                cast: a value the dtype can't hold (e.g. ``np.int64(300)`` for int8)
                raises ValueError, and a non-integral one for an integer dtype is
                refused in zarr v3 and truncated in zarr v2. A bool dataset takes
                only True / False or 0 / 1. A float value is rounded to the dtype;
                a value out of range becomes infinity.
            n_threads (int): number of threads used for chunk I/O (default: 1).
            shards (tuple): shard shape, a multiple of ``chunks``; enables the
                ``sharding_indexed`` codec (only zarr v3) (default: None).
            chunk_key_encoding (str): ``'default'`` (keys nested under ``c/``) or
                ``'v2'`` (flat keys) (only zarr v3) (default: 'default').
            dimension_names (tuple): names of the dimensions, ``None`` for an unnamed
                dimension (only zarr v3) (default: None).
            transpose_order (tuple): axis permutation applied to each chunk before it is
                stored, with ``numpy.transpose`` semantics (e.g. ``(2, 1, 0)`` stores
                chunks in Fortran order); adds the ``transpose`` codec (only zarr v3)
                (default: None).
            crc32c (bool): append a CRC32C checksum to every chunk (inner chunk when
                sharded), verified on read; adds the ``crc32c`` codec after the
                compressor (only zarr v3) (default: False).
            **compression_options: options for the compression library.

        Returns:
            ``Dataset``: the new dataset.
        """

        if not self._handle.mode().can_write():
            raise ValueError("Cannot create dataset with read-only permissions.")
        if name in self:
            raise KeyError("Dataset %s is already existing." % name)

        # For nested paths, create intermediate groups with proper metadata
        parts = name.lstrip('/').split('/')
        if len(parts) > 1:
            group = self
            for part in parts[:-1]:
                group = group.require_group(part)
            return group.create_dataset(parts[-1], shape, dtype,
                                        data, chunks, compression,
                                        fillvalue, n_threads,
                                        shards=shards,
                                        chunk_key_encoding=chunk_key_encoding,
                                        dimension_names=dimension_names,
                                        transpose_order=transpose_order,
                                        crc32c=crc32c,
                                        **compression_options)

        return Dataset._create_dataset(self, name, shape, dtype,
                                       data, chunks, compression,
                                       fillvalue, n_threads,
                                       compression_options,
                                       self._dimension_separator,
                                       zarr_format=self._zarr_format,
                                       shards=shards,
                                       chunk_key_encoding=chunk_key_encoding,
                                       dimension_names=dimension_names,
                                       transpose_order=transpose_order,
                                       crc32c=crc32c)

    def require_dataset(self, name, shape,
                        dtype=None, chunks=None,
                        n_threads=1, **kwargs):
        """ Require dataset.

        Require dataset in the group.
        Will create the dataset if it does not exist, otherwise returns
        existing dataset. If the dataset already exists, consistency with the
        arguments ``shape``, ``dtype`` (if given) and ``chunks`` (if given) is enforced.

        Args:
            name (str): name of the dataset.
            shape (tuple): shape of the dataset.
            dtype (str or np.dtpye): datatype of dataset (default: None).
            chunks (tuple): chunk sizes of the dataset (default: None).
            n_threads (int): number of threads used for chunk I/O (default: 1).
            **kwargs: additional arguments that will only be used for creation
                if the dataset does not exist.

        Returns:
            ``Dataset``: the required dataset.
        """
        # NOTE write permissions are only required if the dataset does not exist;
        # _require_dataset checks this on its creation path
        return Dataset._require_dataset(self, name, shape, dtype, chunks,
                                        n_threads, dimension_separator=self._dimension_separator,
                                        zarr_format=self._zarr_format, **kwargs)

    def visititems(self, func, _root=None):
        """ Recursively visit names and objects in this group.

        You supply a callable (function, method or callable object); it will be
        called exactly once for each member of this group and every group below
        it, with the signature ``func(name, obj)`` where ``name`` is the
        member's path relative to this group and ``obj`` is the
        :class:`Group` / :class:`Dataset`. Returning ``None`` continues the
        iteration; returning anything else stops it and that value becomes the
        return value of :meth:`visititems`. No particular iteration order within
        a group is guaranteed.

        Args:
            func (callable): callable invoked as ``func(name, obj)`` for each member.

        Returns:
            The first non-None value returned by ``func``, or None if it never
            returned one.

        Example:
            >>> # collect the paths of all datasets in the file
            >>> mylist = []
            >>> def func(name, obj):
            ...     if isinstance(obj, Dataset):
            ...         mylist.append(name)
            >>> f = File('foo.n5')
            >>> f.visititems(func)
        """
        _root = self._handle if _root is None else _root
        for name, obj in self.items():
            # the name needs to be relative to the root object visititems was called on
            name = _root.relative_path(obj._handle)
            func_ret = func(name, obj)
            if func_ret is not None:
                return func_ret
            if isinstance(obj, Group):
                # a non-None result from a nested call stops the iteration and is
                # propagated to the caller (h5py semantics)
                func_ret = obj.visititems(func, _root=_root)
                if func_ret is not None:
                    return func_ret
