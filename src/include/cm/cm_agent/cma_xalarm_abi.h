/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * CM is licensed under Mulan PSL v2.
 * -------------------------------------------------------------------------
 *
 * cma_xalarm_abi.h
 *
 * Local copy of new-version libxalarm ABI (sysSentry), so CM can compile
 * without libxalarm-devel and load libxalarm.so at runtime via dlopen.
 * Keep layout/signatures aligned with openEuler sysSentry register_xalarm.h
 * (new API: xalarm_report_event 3-arg, xalarm_unregister_event **).
 * -------------------------------------------------------------------------
 */
#ifndef CMA_XALARM_ABI_H
#define CMA_XALARM_ABI_H

#ifdef ENABLE_XALARMD

#include <stdbool.h>
#include <stddef.h>
#include <sys/time.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CMA_XALARM_INFO_MAX_PARAS_LEN 8192
#define CMA_XALARM_MAX_NUM_OF_ALARM_ID 128

#define CMA_XALARM_MINOR_ALM 1
#define CMA_XALARM_MAJOR_ALM 2
#define CMA_XALARM_CRITICAL_ALM 3

#define CMA_XALARM_TYPE_OCCUR 1
#define CMA_XALARM_TYPE_RECOVER 2

/* socket communication format (must match libxalarm) */
struct alarm_info {
    unsigned short usAlarmId;
    unsigned char ucAlarmLevel;
    unsigned char ucAlarmType;
    struct timeval AlarmTime;
    char pucParas[CMA_XALARM_INFO_MAX_PARAS_LEN];
};

struct alarm_subscription_info {
    int id_list[CMA_XALARM_MAX_NUM_OF_ALARM_ID];
    unsigned int len;
};

struct alarm_msg {
    unsigned short usAlarmId;
    struct timeval AlarmTime;
    char pucParas[CMA_XALARM_INFO_MAX_PARAS_LEN];
};

struct alarm_register {
    int register_fd;
    char alarm_enable_bitmap[CMA_XALARM_MAX_NUM_OF_ALARM_ID];
};

typedef void (*alarm_callback_func)(struct alarm_info *palarm);

/* Field accessors implemented locally (same semantics as libxalarm helpers). */
static inline unsigned short xalarm_getid(const struct alarm_info *palarm)
{
    return (palarm == NULL) ? 0 : palarm->usAlarmId;
}

static inline unsigned char xalarm_gettype(const struct alarm_info *palarm)
{
    return (palarm == NULL) ? 0 : palarm->ucAlarmType;
}

static inline unsigned char xalarm_getlevel(const struct alarm_info *palarm)
{
    return (palarm == NULL) ? 0 : palarm->ucAlarmLevel;
}

static inline long long xalarm_gettime(const struct alarm_info *palarm)
{
    if (palarm == NULL) {
        return 0;
    }
    return ((long long)palarm->AlarmTime.tv_sec * 1000LL) +
        ((long long)palarm->AlarmTime.tv_usec / 1000LL);
}

static inline char *xalarm_getdesc(const struct alarm_info *palarm)
{
    return (palarm == NULL) ? NULL : (char *)palarm->pucParas;
}

#ifdef __cplusplus
}
#endif

#endif /* ENABLE_XALARMD */

#endif /* CMA_XALARM_ABI_H */
