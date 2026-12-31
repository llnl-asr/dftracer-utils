// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_EXPORT_H
#define DFTRACER_UTILS_COMMON_EXPORT_H

/*
 * Symbol visibility for the dftracer-utils stable C ABIs. Freestanding - pure
 * preprocessor, no includes - so even a self-contained plugin ABI can use it.
 *
 *   DFTU_EXPORT         mark a stable-ABI symbol default-visible, so it stays
 *                      exported even when the library hides symbols by default.
 *   DFTU_PLUGIN_EXPORT  a plugin's exported entry point (same effect as
 *                      DFTU_EXPORT, named for intent at the plugin edge).
 *   DFTRACER_UTILS_DATA  a variable that a program or an inline function of a
 *                      header reads. What links the DLL must import it by
 *                      name; a function needs no such mark. The CMake target
 *                      and the pkg-config file of the DLL define
 *                      DFTRACER_UTILS_SHARED.
 *   DFTRACER_UTILS_TEMPLATE_EXPORT  an explicit instantiation of a template
 *                      whose body no public header has. The list of exported
 *                      functions of the DLL leaves out templates.
 */
#if defined(_WIN32) || defined(__CYGWIN__)
#define DFTU_EXPORT __declspec(dllexport)
#elif defined(__GNUC__) || defined(__clang__)
#define DFTU_EXPORT __attribute__((visibility("default")))
#else
#define DFTU_EXPORT
#endif

#define DFTU_PLUGIN_EXPORT DFTU_EXPORT

#if defined(_WIN32) && defined(DFTRACER_UTILS_SHARED)
#define DFTRACER_UTILS_DATA __declspec(dllimport)
#else
#define DFTRACER_UTILS_DATA
#endif

#if defined(_WIN32)
#define DFTRACER_UTILS_TEMPLATE_EXPORT __declspec(dllexport)
#else
#define DFTRACER_UTILS_TEMPLATE_EXPORT
#endif

#endif  // DFTRACER_UTILS_COMMON_EXPORT_H
