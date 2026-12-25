addPythonModule(
    NESTED_NAME
        z5py
    SOURCES
        z5py.cxx
        attributes.cxx
        dataset.cxx
        factory.cxx
        handles.cxx
        util.cxx
    LIBRARIES
        ${COMPRESSION_LIBRARIES} 
        ${FILESYSTEM_LIBRARIES}
        ${CLOUD_LIBRARIES}
        ${CMAKE_THREAD_LIBS_INIT}
)

# Only Debug builds print the nanobind leak warnings at interpreter exit (see z5py.cxx).
target_compile_definitions(_z5py PRIVATE $<$<CONFIG:Debug>:Z5PY_LEAK_WARNINGS>)
