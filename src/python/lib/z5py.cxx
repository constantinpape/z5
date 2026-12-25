#include <nanobind/nanobind.h>
#include <nanobind/stl/map.h>
#include <nanobind/stl/string.h>

#include "z5/common.hxx"

namespace nb = nanobind;


namespace z5 {

    // export functions for the submodules
    void exportAttributes(nb::module_ &);
    void exportDataset(nb::module_ &);
    void exportFactory(nb::module_ &);
    void exportHandles(nb::module_ &);
    void exportUtils(nb::module_ &);

    void exportCompilerFlags(nb::module_ & m) {
        m.def("get_available_codecs", &getAvailableCodecs);
        m.def("get_available_backends", &getAvailableBackends);
    }
}


NB_MODULE(_z5py, module) {
    module.doc() = "z5py: z5 python bindings";

    // nanobind reports each bound object that is still alive when the interpreter exits.
    // Python does not always free all objects at exit, for example objects that a daemon
    // thread or a Qt widget holds. These reports are false alarms for users, so only
    // Debug builds keep them. Note: the setting is shared with other nanobind extensions
    // that use the same nanobind ABI.
#ifndef Z5PY_LEAK_WARNINGS
    nb::set_leak_warnings(false);
#endif

    using namespace z5;
    exportAttributes(module);
    exportCompilerFlags(module);
    exportDataset(module);
    exportHandles(module);
    exportFactory(module);
    exportUtils(module);
}
