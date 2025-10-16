#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <stdlib.h>
LOG_MODULE_REGISTER(app, CONFIG_LOG_DEFAULT_LEVEL);

/* ---- Tipos e configuração ---- */
enum sensor_kind { SENSOR_TEMP = 0, SENSOR_HUM = 1 };

struct sample {
    enum sensor_kind kind;
    int16_t value_x10;      /* valor * 10 (24.3°C => 243) */
    int64_t ts_ms;
};

/* Filas: entrada (in), saída válida (out), erros (err) */
#define Q_DEPTH 16
K_MSGQ_DEFINE(in_q,  sizeof(struct sample), Q_DEPTH, 4);
K_MSGQ_DEFINE(out_q, sizeof(struct sample), Q_DEPTH, 4);
K_MSGQ_DEFINE(err_q, sizeof(struct sample), Q_DEPTH, 4);

/* Conversão dos limites para escala x10 */
#define TMIN_X10 (CONFIG_AT3_TEMP_MIN_C * 10)
#define TMAX_X10 (CONFIG_AT3_TEMP_MAX_C * 10)
#define HMIN_X10 (CONFIG_AT3_HUM_MIN_PCT * 10)
#define HMAX_X10 (CONFIG_AT3_HUM_MAX_PCT * 10)

/* Simuladores de sensor (determinísticos, sem RNG) */
static int16_t next_temp_x10(void)
{
    /* ciclo: 22→24→26→28→31(borda)→33(ruim)→20→18(borda)→15(ruim)... */
    static int idx;
    const int16_t pattern[] = {220,240,260,280,310,330,200,180,150,250};
    int16_t v = pattern[idx++ % (int)(sizeof(pattern)/sizeof(pattern[0]))];
    return v;
}

static int16_t next_hum_x10(void)
{
    /* ciclo: 45→50→55→60→72(ruim)→68(borda alta)→40(borda)→35(ruim)→65 */
    static int idx;
    const int16_t pattern[] = {450,500,550,600,720,680,400,350,650};
    int16_t v = pattern[idx++ % (int)(sizeof(pattern)/sizeof(pattern[0]))];
    return v;
}
/* ---- Produtores ---- */
static void producer_temp(void *a, void *b, void *c)
{
    ARG_UNUSED(a); ARG_UNUSED(b); ARG_UNUSED(c);
    while (1) {
        struct sample s = {
            .kind = SENSOR_TEMP,
            .value_x10 = next_temp_x10(),
            .ts_ms = k_uptime_get(),
        };
        k_msgq_put(&in_q, &s, K_FOREVER);
        LOG_DBG("[P-TEMP] %d.%d C", s.value_x10/10, abs(s.value_x10%10));
        k_msleep(300);
    }
}

static void producer_hum(void *a, void *b, void *c)
{
    ARG_UNUSED(a); ARG_UNUSED(b); ARG_UNUSED(c);
    while (1) {
        struct sample s = {
            .kind = SENSOR_HUM,
            .value_x10 = next_hum_x10(),
            .ts_ms = k_uptime_get(),
        };
        k_msgq_put(&in_q, &s, K_FOREVER);
        LOG_DBG("[P-HUM] %d.%d %%", s.value_x10/10, abs(s.value_x10%10));
        k_msleep(500);
    }
}

/* ---- Filtro ---- */
static bool valid_temp(int16_t x10)
{
    return x10 >= TMIN_X10 && x10 <= TMAX_X10;
}

static bool valid_hum(int16_t x10)
{
    return x10 >= HMIN_X10 && x10 <= HMAX_X10;
}

static void filter_thread(void *a, void *b, void *c)
{
    ARG_UNUSED(a); ARG_UNUSED(b); ARG_UNUSED(c);
    struct sample s;
    while (1) {
        k_msgq_get(&in_q, &s, K_FOREVER);
        bool ok = false;

        if (s.kind == SENSOR_TEMP) {
            ok = valid_temp(s.value_x10);
        } else {
            ok = valid_hum(s.value_x10);
        }

        if (ok) {
            k_msgq_put(&out_q, &s, K_FOREVER);
            LOG_INF("[FILTER->OUT] %s = %d.%d",
                    s.kind == SENSOR_TEMP ? "TEMP" : "HUM",
                    s.value_x10/10, abs(s.value_x10%10));
        } else {
            k_msgq_put(&err_q, &s, K_FOREVER);
            LOG_WRN("[FILTER->ERR] %s fora da faixa: %d.%d",
                    s.kind == SENSOR_TEMP ? "TEMP" : "HUM",
                    s.value_x10/10, abs(s.value_x10%10));
        }
    }
}
/* ---- Consumidor (somente dados válidos) ---- */
static void consumer_thread(void *a, void *b, void *c)
{
    ARG_UNUSED(a); ARG_UNUSED(b); ARG_UNUSED(c);
    struct sample s;
    while (1) {
        k_msgq_get(&out_q, &s, K_FOREVER);
        if (s.kind == SENSOR_TEMP) {
            LOG_INF("[CONSUMER] TEMP %d.%d C @%lldms",
                    s.value_x10/10, abs(s.value_x10%10), s.ts_ms);
        } else {
            LOG_INF("[CONSUMER] HUM  %d.%d %% @%lldms",
                    s.value_x10/10, abs(s.value_x10%10), s.ts_ms);
        }
    }
}

/* ---- Canal separado de log/erro (consome err_q) ---- */
static void error_logger_thread(void *a, void *b, void *c)
{
    ARG_UNUSED(a); ARG_UNUSED(b); ARG_UNUSED(c);
    struct sample s;
    while (1) {
        k_msgq_get(&err_q, &s, K_FOREVER);
        LOG_ERR("[ERR-QUEUE] %s inválido = %d.%d (descartado)",
                s.kind == SENSOR_TEMP ? "TEMP" : "HUM",
                s.value_x10/10, abs(s.value_x10%10));
    }
}

/* ---- Definições de threads ---- */
#define STACKSZ 1024
#define PRIO_PROD  7
#define PRIO_FILT  6
#define PRIO_CONS  7
#define PRIO_ERR   7

K_THREAD_STACK_DEFINE(stk_prod_t, STACKSZ);
K_THREAD_STACK_DEFINE(stk_prod_h, STACKSZ);
K_THREAD_STACK_DEFINE(stk_filt,   STACKSZ);
K_THREAD_STACK_DEFINE(stk_cons,   STACKSZ);
K_THREAD_STACK_DEFINE(stk_err,    STACKSZ);

static struct k_thread th_prod_t, th_prod_h, th_filt, th_cons, th_err;

/* ---- main ---- */
void main(void)
{
    LOG_INF("Atividade 3 - Pipeline de Threads (Produtores -> Filtro -> Consumidor)");

    k_thread_create(&th_prod_t, stk_prod_t, STACKSZ, producer_temp,
                    NULL, NULL, NULL, PRIO_PROD, 0, K_NO_WAIT);
    k_thread_name_set(&th_prod_t, "producer_temp");

    k_thread_create(&th_prod_h, stk_prod_h, STACKSZ, producer_hum,
                    NULL, NULL, NULL, PRIO_PROD, 0, K_NO_WAIT);
    k_thread_name_set(&th_prod_h, "producer_hum");

    k_thread_create(&th_filt, stk_filt, STACKSZ, filter_thread,
                    NULL, NULL, NULL, PRIO_FILT, 0, K_NO_WAIT);
    k_thread_name_set(&th_filt, "filter");

    k_thread_create(&th_cons, stk_cons, STACKSZ, consumer_thread,
                    NULL, NULL, NULL, PRIO_CONS, 0, K_NO_WAIT);
    k_thread_name_set(&th_cons, "consumer");

    k_thread_create(&th_err, stk_err, STACKSZ, error_logger_thread,
                    NULL, NULL, NULL, PRIO_ERR, 0, K_NO_WAIT);
    k_thread_name_set(&th_err, "error_logger");
}
