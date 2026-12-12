/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * CM is licensed under Mulan PSL v2.
 * -------------------------------------------------------------------------
 *
 * cma_xalarm_dl.cpp
 *
 * dlopen wrapper for new-version libxalarm.so.
 * -------------------------------------------------------------------------
 */

#include "cma_xalarm_dl.h"

#ifdef ENABLE_XALARMD

#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <string.h>

#include "cm/cm_elog.h"
#include "cm/cm_misc_base.h"
#include "cma_global_params.h"
#include "cma_main.h"
#include "port.h"
#include "securec.h"

namespace {
const char *g_defaultLibName = "libxalarm.so";
const char *g_defaultLibSoname = "libxalarm.so.1";

typedef int (*XalarmReportEventFn)(unsigned short, char *, size_t);
typedef int (*XalarmRegisterEventFn)(struct alarm_register **, struct alarm_subscription_info);
typedef int (*XalarmGetEventFn)(struct alarm_msg *, struct alarm_register *);
typedef void (*XalarmUnregisterEventFn)(struct alarm_register **);
typedef int (*XalarmRegisterFn)(alarm_callback_func, struct alarm_subscription_info);
typedef void (*XalarmUnRegisterFn)(int);

void *g_xalarmHandle = nullptr;
XalarmReportEventFn g_reportEvent = nullptr;
XalarmRegisterEventFn g_registerEvent = nullptr;
XalarmGetEventFn g_getEvent = nullptr;
XalarmUnregisterEventFn g_unregisterEvent = nullptr;
XalarmRegisterFn g_register = nullptr;
XalarmUnRegisterFn g_unregister = nullptr;

pthread_mutex_t g_xalarmDlLock = PTHREAD_MUTEX_INITIALIZER;
bool g_xalarmDlInited = false;

static void *TryDlopen(const char *libPath)
{
    if (libPath == nullptr || libPath[0] == '\0') {
        return nullptr;
    }
    dlerror();
    void *handle = dlopen(libPath, RTLD_NOW | RTLD_LOCAL);
    if (handle != nullptr) {
        write_runlog(LOG, "dlopen(%s) success for libxalarm.\n", libPath);
        return handle;
    }
    const char *err = dlerror();
    write_runlog(DEBUG1, "dlopen(%s) failed: %s\n", libPath, (err != nullptr) ? err : "unknown");
    return nullptr;
}

static void *OpenXalarmLibrary()
{
    void *handle = nullptr;
    const char *cfgPath = g_xalarmLibPath;

    /* Prefer user-configured path/name (same idea as openGauss ubs_mem_path). */
    if (cfgPath[0] != '\0') {
        handle = TryDlopen(cfgPath);
        if (handle != nullptr) {
            return handle;
        }
        /* Absolute path must succeed as specified; do not silently fall back. */
        if (cfgPath[0] == '/') {
            write_runlog(ERROR, "failed to dlopen configured xalarm_lib_path=\"%s\".\n", cfgPath);
            return nullptr;
        }
    }

    /* Relative/default name: try common sonames via linker search path. */
    if (cfgPath[0] == '\0' || strcmp(cfgPath, g_defaultLibName) == 0) {
        handle = TryDlopen(g_defaultLibName);
        if (handle != nullptr) {
            return handle;
        }
        handle = TryDlopen(g_defaultLibSoname);
        if (handle != nullptr) {
            return handle;
        }
    }
    return nullptr;
}

static bool ResolveSymbol(void *handle, const char *name, void **out)
{
    dlerror();
    void *sym = dlsym(handle, name);
    const char *err = dlerror();
    if (sym == nullptr || err != nullptr) {
        write_runlog(ERROR, "dlsym(%s) failed: %s\n", name, (err != nullptr) ? err : "null symbol");
        *out = nullptr;
        return false;
    }
    *out = sym;
    return true;
}

static void ClearSymbols()
{
    g_reportEvent = nullptr;
    g_registerEvent = nullptr;
    g_getEvent = nullptr;
    g_unregisterEvent = nullptr;
    g_register = nullptr;
    g_unregister = nullptr;
}

static bool LoadSymbols(void *handle)
{
    void *sym = nullptr;

    if (!ResolveSymbol(handle, "xalarm_report_event", &sym)) {
        return false;
    }
    g_reportEvent = reinterpret_cast<XalarmReportEventFn>(sym);

    if (!ResolveSymbol(handle, "xalarm_register_event", &sym)) {
        return false;
    }
    g_registerEvent = reinterpret_cast<XalarmRegisterEventFn>(sym);

    if (!ResolveSymbol(handle, "xalarm_get_event", &sym)) {
        return false;
    }
    g_getEvent = reinterpret_cast<XalarmGetEventFn>(sym);

    if (!ResolveSymbol(handle, "xalarm_unregister_event", &sym)) {
        return false;
    }
    g_unregisterEvent = reinterpret_cast<XalarmUnregisterEventFn>(sym);

    if (!ResolveSymbol(handle, "xalarm_Register", &sym)) {
        return false;
    }
    g_register = reinterpret_cast<XalarmRegisterFn>(sym);

    if (!ResolveSymbol(handle, "xalarm_UnRegister", &sym)) {
        return false;
    }
    g_unregister = reinterpret_cast<XalarmUnRegisterFn>(sym);
    return true;
}
}  // namespace

bool CmaXalarmDlInit(void)
{
    (void)pthread_mutex_lock(&g_xalarmDlLock);
    if (g_xalarmDlInited && g_xalarmHandle != nullptr) {
        (void)pthread_mutex_unlock(&g_xalarmDlLock);
        return true;
    }

    ClearSymbols();
    void *handle = OpenXalarmLibrary();
    if (handle == nullptr) {
        write_runlog(ERROR, "failed to dlopen libxalarm (xalarm_lib_path=\"%s\"), feature unavailable.\n",
            g_xalarmLibPath);
        g_xalarmDlInited = true;
        g_xalarmHandle = nullptr;
        (void)pthread_mutex_unlock(&g_xalarmDlLock);
        return false;
    }

    if (!LoadSymbols(handle)) {
        write_runlog(ERROR, "failed to resolve required new-ABI symbols from libxalarm.\n");
        (void)dlclose(handle);
        ClearSymbols();
        g_xalarmHandle = nullptr;
        g_xalarmDlInited = true;
        (void)pthread_mutex_unlock(&g_xalarmDlLock);
        return false;
    }

    g_xalarmHandle = handle;
    g_xalarmDlInited = true;
    (void)pthread_mutex_unlock(&g_xalarmDlLock);
    return true;
}

void CmaXalarmDlFini(void)
{
    (void)pthread_mutex_lock(&g_xalarmDlLock);
    ClearSymbols();
    if (g_xalarmHandle != nullptr) {
        (void)dlclose(g_xalarmHandle);
        g_xalarmHandle = nullptr;
    }
    g_xalarmDlInited = false;
    (void)pthread_mutex_unlock(&g_xalarmDlLock);
}

bool CmaXalarmDlReady(void)
{
    return (g_xalarmHandle != nullptr && g_reportEvent != nullptr && g_registerEvent != nullptr &&
        g_getEvent != nullptr && g_unregisterEvent != nullptr && g_register != nullptr &&
        g_unregister != nullptr);
}

void CmaXalarmLoadLibPathConfig(const char *configFile)
{
    char pathBuf[MAX_PATH_LEN] = {0};
    errno_t rc = strcpy_s(pathBuf, sizeof(pathBuf), "libxalarm.so");
    securec_check_errno(rc, (void)rc);

    if (configFile != nullptr &&
        get_config_param(configFile, "xalarm_lib_path", pathBuf, sizeof(pathBuf)) >= 0) {
        /* Strip optional single quotes first, then validate path content. */
        char *path = pathBuf;
        size_t len = strlen(path);
        const size_t quotedPathMinLen = 2; /* opening + closing quote */
        if (len >= quotedPathMinLen && path[0] == '\'' && path[len - 1] == '\'') {
            path[len - 1] = '\0';
            ++path;
        }
        if (path[0] == '\0' || strcmp(path, "''") == 0) {
            path = pathBuf;
            rc = strcpy_s(pathBuf, sizeof(pathBuf), "libxalarm.so");
            securec_check_errno(rc, (void)rc);
        } else if (path != pathBuf) {
            rc = memmove_s(pathBuf, sizeof(pathBuf), path, strlen(path) + 1);
            securec_check_errno(rc, (void)rc);
        }
        check_input_for_security(pathBuf);
    }

    canonicalize_path(pathBuf);
    rc = strcpy_s(g_xalarmLibPath, sizeof(g_xalarmLibPath), pathBuf);
    securec_check_errno(rc, (void)rc);
    write_runlog(LOG, "xalarm_lib_path is set to \"%s\".\n", g_xalarmLibPath);
}

int xalarm_report_event(unsigned short usAlarmId, char *pucParas, size_t len)
{
    if (g_reportEvent == nullptr) {
        return -ENODEV;
    }
    return g_reportEvent(usAlarmId, pucParas, len);
}

int xalarm_register_event(struct alarm_register **register_info, struct alarm_subscription_info id_filter)
{
    if (g_registerEvent == nullptr) {
        return -ENODEV;
    }
    return g_registerEvent(register_info, id_filter);
}

int xalarm_get_event(struct alarm_msg *msg, struct alarm_register *register_info)
{
    if (g_getEvent == nullptr) {
        return -ENODEV;
    }
    return g_getEvent(msg, register_info);
}

void xalarm_unregister_event(struct alarm_register **register_info)
{
    if (g_unregisterEvent == nullptr) {
        return;
    }
    g_unregisterEvent(register_info);
}

int xalarm_Register(alarm_callback_func callback, struct alarm_subscription_info id_filter)
{
    if (g_register == nullptr) {
        return -1;
    }
    return g_register(callback, id_filter);
}

void xalarm_UnRegister(int client_id)
{
    if (g_unregister == nullptr) {
        return;
    }
    g_unregister(client_id);
}

#endif /* ENABLE_XALARMD */
