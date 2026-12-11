/*
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * CM is licensed under Mulan PSL v2.
 * -------------------------------------------------------------------------
 *
 * cma_xalarm_dl.h
 *
 * Runtime loader for system libxalarm.so (new ABI only).
 * -------------------------------------------------------------------------
 */
#ifndef CMA_XALARM_DL_H
#define CMA_XALARM_DL_H

#ifdef ENABLE_XALARMD

#include "cma_xalarm_abi.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Load libxalarm (path from g_xalarmLibPath / cm_agent xalarm_lib_path) and resolve new-ABI symbols. */
bool CmaXalarmDlInit(void);
void CmaXalarmDlFini(void);
bool CmaXalarmDlReady(void);
/* Load xalarm_lib_path from cm_agent.conf at startup; change requires cm_agent restart. */
void CmaXalarmLoadLibPathConfig(const char *configFile);

/*
 * Thin wrappers over dlsym'd new-ABI APIs.
 * Return negative errno-style values when library is not loaded.
 */
int xalarm_report_event(unsigned short usAlarmId, char *pucParas, size_t len);
int xalarm_register_event(struct alarm_register **register_info, struct alarm_subscription_info id_filter);
int xalarm_get_event(struct alarm_msg *msg, struct alarm_register *register_info);
void xalarm_unregister_event(struct alarm_register **register_info);

int xalarm_Register(alarm_callback_func callback, struct alarm_subscription_info id_filter);
void xalarm_UnRegister(int client_id);

#ifdef __cplusplus
}
#endif

#endif /* ENABLE_XALARMD */

#endif /* CMA_XALARM_DL_H */
