/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * CM is licensed under Mulan PSL v2.
 * -------------------------------------------------------------------------
 *
 * cma_xalarm_event_compat.h
 *
 * Map struct alarm_msg (xalarm_get_event) to struct alarm_info so existing
 * xalarm_get* / HandleXalarm* logic can stay unchanged.
 * Uses local new-ABI definitions + runtime dlopen wrappers.
 * -------------------------------------------------------------------------
 */
#ifndef CMA_XALARM_EVENT_COMPAT_H
#define CMA_XALARM_EVENT_COMPAT_H

#ifdef ENABLE_XALARMD

#include "cma_xalarm_dl.h"
#include "securec.h"

#ifdef __cplusplus
extern "C" {
#endif

static inline void CmaXalarmUnregisterEvent(struct alarm_register **register_holder)
{
    if (register_holder == NULL) {
        return;
    }
    xalarm_unregister_event(register_holder);
}

/**
 * Copy fields from alarm_msg into alarm_info for use with xalarm_getid() etc.
 * Layout follows libxalarm / openEuler xalarmd documentation (alarm_info).
 */
static inline void CmaXalarmMsgToAlarmInfo(const struct alarm_msg *msg, struct alarm_info *out)
{
    if (msg == NULL || out == NULL) {
        return;
    }
    (void)memset_s(out, sizeof(*out), 0, sizeof(*out));
    out->usAlarmId = msg->usAlarmId;
    out->AlarmTime = msg->AlarmTime;
    (void)strncpy_s(out->pucParas, sizeof(out->pucParas), msg->pucParas, sizeof(out->pucParas) - 1);
    out->pucParas[sizeof(out->pucParas) - 1] = '\0';
}

#ifdef __cplusplus
}
#endif

#endif /* ENABLE_XALARMD */

#endif /* CMA_XALARM_EVENT_COMPAT_H */
