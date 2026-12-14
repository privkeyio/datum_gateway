/*
 *
 * DATUM Gateway
 * Decentralized Alternative Templates for Universal Mining
 *
 * This file is part of CONVOY's Bitcoin mining decentralization
 * project, DATUM.
 *
 * https://convoy.xyz
 *
 * ---
 *
 * Copyright (c) 2024-2026 Bitcoin Ocean, LLC, Jason Hughes, and individual contributors
 *
 * Permission is hereby granted, free of charge, to any person obtaining
 * a copy of this software and associated documentation files (the
 * "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish,
 * distribute, sublicense, and/or sell copies of the Software, and to
 * permit persons to whom the Software is furnished to do so, subject to
 * the following conditions:
 *
 * The above copyright notice and this permission notice shall be
 * included in all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
 * OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY
 * CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT,
 * TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 *
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <errno.h>
#include <jansson.h>
#include <inttypes.h>
#include <curl/curl.h>
#include <stdatomic.h>
#include <signal.h>
#include <poll.h>
#include <fcntl.h>
#include <sys/eventfd.h>

#include "datum_gateway.h"
#include "datum_jsonrpc.h"
#include "datum_utils.h"
#include "datum_blocktemplates.h"
#include "datum_conf.h"
#include "datum_stratum.h"
#include "datum_pow.h"
#include "datum_protocol.h"

volatile sig_atomic_t new_notify = 0;
atomic_int new_notify_threadsafe = 0;
atomic_int notify_othercause = 0;
static pthread_mutex_t new_notify_lock = PTHREAD_MUTEX_INITIALIZER;
/* Held false from a non-prime new-block until a prime notification,
 * and only when reuse is configured and the pool is up. While false,
 * standard jobs are not published, so they cannot fetch a fresh coinbaser
 * and close the priority job's id. A dropped pool stops the hold: jobs
 * solo through the normal not-active path. */
static atomic_bool pool_tip_acked = true;
static pthread_mutex_t pool_tip_lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned char pool_tip_hash[32] = { 0 };
void datum_blocktemplates_prime_acked(void);
static atomic_bool pool_proven = true;
static bool prime_since_block = false;
static bool notify_log_pending = false;
static bool notify_released = false;
volatile char new_notify_blockhash[256] = { 0 };
volatile int new_notify_height = 0;
static const char *new_notify_source = NULL;
static bool new_notify_bare = true;
static atomic_int notify_refresh = 0;
static int empty_done_fd = -1;
static int empty_done_write_fd = -1;

int templates_wake_fd = -1;
int templates_wake_write_fd = -1;

void datum_blocktemplates_init_wake(void) {
	templates_wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
#ifdef __linux__
	if (templates_wake_fd < 0) {
		DLOG_ERROR("eventfd for block templates failed: %s; falling back to timed sleep", strerror(errno));
	} else {
		templates_wake_write_fd = templates_wake_fd;
	}
#else
	int pipefds[2];
	if (pipe(pipefds) != 0) {
		DLOG_ERROR("pipe for block templates failed: %s; falling back to timed sleep", strerror(errno));
		templates_wake_fd = -1;
		templates_wake_write_fd = -1;
	} else {
		templates_wake_fd = pipefds[0];
		templates_wake_write_fd = pipefds[1];
		fcntl(templates_wake_fd, F_SETFL, O_NONBLOCK);
		fcntl(templates_wake_write_fd, F_SETFL, O_NONBLOCK);
		fcntl(templates_wake_fd, F_SETFD, FD_CLOEXEC);
		fcntl(templates_wake_write_fd, F_SETFD, FD_CLOEXEC);
	}
#endif
}

void datum_blocktemplates_init_empty_wake(void) {
	int pipefds[2];

	empty_done_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	if (empty_done_fd >= 0) empty_done_write_fd = empty_done_fd;
	else if (pipe(pipefds) == 0) {
		empty_done_fd = pipefds[0];
		empty_done_write_fd = pipefds[1];
		fcntl(empty_done_fd, F_SETFL, O_NONBLOCK);
		fcntl(empty_done_write_fd, F_SETFL, O_NONBLOCK);
	}
}

void datum_blocktemplates_signal_empty_done(void) {
    if (empty_done_write_fd >= 0) {
        uint64_t one = 1;
        (void)write(empty_done_write_fd, &one, sizeof(one));
    }
}

void datum_blocktemplates_wake(void) {
	if (templates_wake_write_fd >= 0) {
		int saved = errno;
		uint64_t one = 1;
		(void)write(templates_wake_write_fd, &one, sizeof(one));
		errno = saved;
	}
}

void datum_blocktemplates_notifynew_sighandler() {
	new_notify = 1;
	datum_blocktemplates_wake();
}

void datum_blocktemplates_notifynew(const char * const prevhash, const int height, const char *source) {
	bool released = false;
	pthread_mutex_lock(&pool_tip_lock);
	new_notify_source = source ? source : "unknown";
	new_notify_bare = !(prevhash && prevhash[0]);
	if (source && strcmp(source, "prime") == 0) {
		released = !atomic_exchange(&pool_tip_acked, true);
		prime_since_block = true;
	}
	pthread_mutex_unlock(&pool_tip_lock);
	if (released) {
		notify_released = true;
		datum_blocktemplates_prime_acked();
	}
	if (prevhash && *prevhash) pthread_mutex_lock(&new_notify_lock);
	new_notify_threadsafe = 1;
	if (prevhash) {
		if (prevhash[0]) {
			strncpy((char *)new_notify_blockhash, prevhash, 66);
			if (height > new_notify_height) {
				new_notify_height = height;
			}
			pthread_mutex_unlock(&new_notify_lock);
		}
	}
	datum_blocktemplates_wake();
}

void datum_blocktemplates_prime_acked(void) {
	atomic_store(&pool_tip_acked, true);
	datum_blocktemplates_notify_refresh();
}

/* A late coinbaser answer can release a hold, but only for the
 * exact tip whose priority job is currently being held. */
bool datum_blocktemplates_coinbaser_late_answer(const unsigned char *tip) {
	bool released = false;
	bool held;

	if (!tip) return false;

	pthread_mutex_lock(&pool_tip_lock);
	held = !atomic_load(&pool_tip_acked);
	if (held && memcmp(pool_tip_hash, tip, 32) == 0) {
		atomic_store(&pool_tip_acked, true);
		released = true;
	}
	pthread_mutex_unlock(&pool_tip_lock);

	if (released) {
		notify_released = true;
		datum_blocktemplates_prime_acked();
	} else if (!held) {
		/* Preserve the existing late-answer refresh behavior when
		 * there is no outstanding hold. */
		datum_blocktemplates_notify_refresh();
	}
	return released;
}

/* Release the hold only for the tip that was held. A successful coinbaser
 * parse for tip A must not release a hold set for tip B. A provisional
 * reuse does not set exact_ready, so the caller gates on that. */
bool datum_blocktemplates_release_hold(const unsigned char *tip) {
	bool released = false;
	if (!tip) return false;
	pthread_mutex_lock(&pool_tip_lock);
	if (!atomic_load(&pool_tip_acked) && memcmp(pool_tip_hash, tip, 32) == 0) {
		atomic_store(&pool_tip_acked, true);
		released = true;
	}
	pthread_mutex_unlock(&pool_tip_lock);
	if (released) {
		datum_blocktemplates_prime_acked();
	}
	return released;
}

/* The wait loop records a notification. The new-block path, or the
 * release in notifynew, emits one combined line once the outcome is known.
 * action is " + HOLD", " + RELEASE", or NULL for the plain fallthrough. */
static void datum_blocktemplates_log_notify(const char *action) {
	const char *src = new_notify_source ? new_notify_source : "unknown";
	if (new_notify_height && src && strcmp(src, "fallback") == 0) new_notify_height = 0;
	if (new_notify_bare) {
		DLOG_INFO("NEW NETWORK BLOCK NOTIFICATION%s (bare, %s)", action ? action : "", src);
	} else {
		DLOG_INFO("NEW NETWORK BLOCK NOTIFICATION%s (full, %s): %s (%d)",
			action ? action : "", src, new_notify_blockhash, new_notify_height);
	}
	notify_log_pending = false;
	notify_released = false;
}

void datum_blocktemplates_notify_othercause() {
	notify_othercause = 1;
	datum_blocktemplates_wake();
}

void datum_blocktemplates_pool_unproven(void) {
	atomic_store(&pool_proven, false);
}

void datum_blocktemplates_pool_proven(void) {
	if (!atomic_exchange(&pool_proven, true))
		datum_blocktemplates_notify_refresh();
}

/* Ask for a standard job on the current tip now, served at once rather than
 * paced: used when the pool's split arrives after miners were given a
 * provisional one, or after the first split ends solo-until-first-split. */
void datum_blocktemplates_notify_refresh(void) {
	atomic_store(&notify_refresh, 1);
	datum_blocktemplates_wake();
}

bool datum_blocktemplates_take_refresh(void) {
	return atomic_exchange(&notify_refresh, 0) != 0;
}

bool datum_blocktemplates_abw_ready(T_DATUM_TEMPLATE_DATA *block_template,
	bool datum_active, bool abw_required) {
	if (!block_template) return false;
	if (!datum_active || !abw_required) return true;
	return datum_protocol_abw_apply_active(block_template);
}

T_DATUM_TEMPLATE_DATA *template_data = NULL;

int next_template_index = 0;
static uint64_t next_template_generation = 1;

const char *datum_blocktemplates_error = NULL;

int datum_template_init(void) {
	char *temp = NULL, *ptr = NULL;
	int i,j;
	
	template_data = (T_DATUM_TEMPLATE_DATA *)calloc(sizeof(T_DATUM_TEMPLATE_DATA),MAX_TEMPLATES_IN_MEMORY+1);
	if (!template_data) {
		DLOG_FATAL("Could not allocate RAM for in-memory template data. :( (1)");
		return -1;
	}
	
	// TODO: Be smarter about dependent RAM data and size
	// we're storing both binary and ascii hex versions of all txns for both processing and submitblock speedups
	j = (sizeof(T_DATUM_TEMPLATE_TXN)*16384) + (MAX_BLOCK_SIZE_BYTES*3) + 2000000;
	temp = calloc(j, MAX_TEMPLATES_IN_MEMORY);
	if (!temp) {
		DLOG_FATAL("ERROR: Could not allocate RAM for in-memory template data. :( (2)");
		return -2;
	}
	
	ptr = temp;
	for(i=0;i<MAX_TEMPLATES_IN_MEMORY;i++) {
		template_data[i].local_data = ptr;
		ptr+=j;
		template_data[i].local_data_size = j;
		template_data[i].local_index = i;
	}
	
	DLOG_DEBUG("Allocated %d MB of RAM for template memory", (j*MAX_TEMPLATES_IN_MEMORY)/(1024*1024));
	
	return 1;
}

void datum_template_clear(T_DATUM_TEMPLATE_DATA* p) {
	p->coinbasevalue = 0;
	p->txn_count = 0;
	p->txn_total_size = 0;
	p->txn_data_offset = 0;
	p->txn_total_weight = 0;
	p->txn_total_sigops = 0;
	p->txns = p->local_data;
}

bool datum_gbt_rules_want_blake2b(json_t *gbt) {
	json_t *jval, *rule;
	const char *s;
	size_t ri;
	
	if (!gbt) return false;
	jval = json_object_get(gbt, "rules");
	if (!json_is_array(jval)) return false;
	json_array_foreach(jval, ri, rule) {
		s = json_string_value(rule);
		if (s && s[0] == '!') s++;
		if (s && !strcmp(s, "blake2b")) return true;
	}
	return false;
}

T_DATUM_TEMPLATE_DATA *get_next_template_ptr(void) {
	T_DATUM_TEMPLATE_DATA *p;
	
	if (!template_data) return NULL;
	
	p = &template_data[next_template_index];
	
	datum_template_clear(p);
	p->generation = next_template_generation++;
	if (!next_template_generation) next_template_generation = 1;
	
	next_template_index++;
	if (next_template_index >= MAX_TEMPLATES_IN_MEMORY) {
		next_template_index = 0;
	}
	
	return p;
}

T_DATUM_TEMPLATE_DATA *datum_gbt_parser(json_t *gbt) {
	T_DATUM_TEMPLATE_DATA *tdata;
	const char *s;
	int i,j;
	json_t *tx_array, *jval;
	bool want_blake2b;
	
	tdata = get_next_template_ptr();
	if (!tdata) {
		DLOG_ERROR("Could not get a template pointer.");
		return NULL;
	}
	
	tdata->height = json_integer_value(json_object_get(gbt, "height"));
	if (!tdata->height) {
		DLOG_ERROR("Missing data from GBT JSON (height)");
		return NULL;
	}
	
	tdata->coinbasevalue = json_integer_value(json_object_get(gbt, "coinbasevalue"));
	if (!tdata->coinbasevalue) {
		DLOG_ERROR("Missing data from GBT JSON (coinbasevalue)");
		return NULL;
	}
	
	tdata->mintime = json_integer_value(json_object_get(gbt, "mintime"));
	if (!tdata->mintime) {
		DLOG_ERROR("Missing data from GBT JSON (mintime)");
		return NULL;
	}
	
	tdata->sigoplimit = json_integer_value(json_object_get(gbt, "sigoplimit"));
	if (!tdata->sigoplimit) {
		DLOG_ERROR("Missing data from GBT JSON (sigoplimit)");
		return NULL;
	}
	
	tdata->curtime = json_integer_value(json_object_get(gbt, "curtime"));
	if (!tdata->curtime) {
		DLOG_ERROR("Missing data from GBT JSON (curtime)");
		return NULL;
	}
	
	tdata->sizelimit = json_integer_value(json_object_get(gbt, "sizelimit"));
	if (!tdata->sizelimit) {
		DLOG_ERROR("Missing data from GBT JSON (sizelimit)");
		return NULL;
	}
	
	tdata->weightlimit = json_integer_value(json_object_get(gbt, "weightlimit"));
	if (!tdata->weightlimit) {
		DLOG_ERROR("Missing data from GBT JSON (weightlimit)");
		return NULL;
	}
	
	tdata->version = json_integer_value(json_object_get(gbt, "version"));
	if (!tdata->version) {
		DLOG_ERROR("Missing data from GBT JSON (version)");
		return NULL;
	}

	want_blake2b = datum_gbt_rules_want_blake2b(gbt);
	if (!want_blake2b) {
		DLOG_ERROR("GBT does not support the blake2b rule");
		return NULL;
	}
	
	jval = json_object_get(gbt, "bits");
	if (json_string_length(jval) != 8) {
		DLOG_ERROR("Wrong bits length from GBT JSON");
		return NULL;
	}
	s = json_string_value(jval);
	strcpy(tdata->bits, s);
	
	jval = json_object_get(gbt, "previousblockhash");
	if (json_string_length(jval) != 64) {
		DLOG_ERROR("Missing data from GBT JSON (previousblockhash)");
		return NULL;
	}
	s = json_string_value(jval);
	strcpy(tdata->previousblockhash, s);
	
	jval = json_object_get(gbt, "target");
	if (json_string_length(jval) != 64) {
		DLOG_ERROR("Missing data from GBT JSON (target)");
		return NULL;
	}
	s = json_string_value(jval);
	strcpy(tdata->block_target_hex, s);
	
	jval = json_object_get(gbt, "default_witness_commitment");
	if (json_string_length(jval) < 38 || json_string_length(jval) > 95) {
		DLOG_ERROR("Missing data from GBT JSON (default_witness_commitment)");
		return NULL;
	}
	s = json_string_value(jval);
	strcpy(tdata->default_witness_commitment, s);
	
	// "20000000", "192e17d5", "66256be5"
	// version, bits, time
	// 192e17d5 // gbt format matches stratum for bits
	
	// stash useful binary versions of prevblockhash and nbits
	for(i=0;i<64;i+=2) {
		tdata->previousblockhash_bin[31-(i>>1)] = hex2bin_uchar(&tdata->previousblockhash[i]);
	}
	for(i=0;i<4;i++) {
		tdata->bits_bin[3-i] = hex2bin_uchar(&tdata->bits[i<<1]);
	}
	tdata->bits_uint = upk_u32le(tdata->bits_bin, 0);
	nbits_to_target(tdata->bits_uint, tdata->block_target);
	
	// store binary default witness commitment
	j = strlen(tdata->default_witness_commitment);
	for(i=0;i<j;i+=2) {
		tdata->default_witness_commitment_bin[(i>>1)] = hex2bin_uchar(&tdata->default_witness_commitment[i]);
	}
	
	// Get the txns
	tx_array = json_object_get(gbt, "transactions");
	if (!json_is_array(tx_array)) {
		DLOG_ERROR("Missing data from GBT JSON (transactions)");
		return NULL;
	}
	
	tdata->txn_count = json_array_size(tx_array);
	tdata->txn_data_offset = sizeof(T_DATUM_TEMPLATE_TXN)*tdata->txn_count;
	if (tdata->txn_count > 0) {
		if (tdata->txn_count > 16383) {
			DLOG_ERROR("DATUM Gateway does not support blocks with more than 16383 transactions! %d txns in template.", (int)tdata->txn_count);
			// TODO: Truncate template to 16383 transactions instead. This requires recalculating the witness merkle root and earned fees!
			return NULL;
		}
		for(i=0;i<tdata->txn_count;i++) {
			json_t *tx = json_array_get(tx_array, i);
			if (!tx) {
				DLOG_ERROR("transaction %d not found!", i);
				return NULL;
			}
			if (!json_is_object(tx)) {
				DLOG_ERROR("transaction %d is not an object!", i);
				return NULL;
			}
			
			// index (1 based, like GBT depends)
			tdata->txns[i].index_raw = i+1;
			
			// txid
			jval = json_object_get(tx, "txid");
			if (json_string_length(jval) != 64) {
				DLOG_ERROR("Missing data from GBT JSON transactions[%d] (txid)",i);
				return NULL;
			}
			s = json_string_value(jval);
			strcpy(tdata->txns[i].txid_hex, s);
			hex_to_bin_le(tdata->txns[i].txid_hex, tdata->txns[i].txid_bin);
			
			// hash
			jval = json_object_get(tx, "hash");
			if (json_string_length(jval) != 64) {
				DLOG_ERROR("Missing data from GBT JSON transactions[%d] (hash)",i);
				return NULL;
			}
			s = json_string_value(jval);
			strcpy(tdata->txns[i].hash_hex, s);
			hex_to_bin_le(tdata->txns[i].hash_hex, tdata->txns[i].hash_bin);
			
			// fee
			tdata->txns[i].fee_sats = json_integer_value(json_object_get(tx, "fee"));
			
			// sigops
			tdata->txns[i].sigops = json_integer_value(json_object_get(tx, "sigops"));
			
			// weight
			tdata->txns[i].weight = json_integer_value(json_object_get(tx, "weight"));
			
			// data
			s = json_string_value(json_object_get(tx, "data"));
			if (!s) {
				DLOG_ERROR("Missing data from GBT JSON transactions[%d] (data)",i);
				return NULL;
			}
			
			// size
			tdata->txns[i].size = strlen(s)>>1;
			
			// raw txn data
			tdata->txns[i].txn_data_binary = &((uint8_t *)tdata->local_data)[tdata->txn_data_offset];
			tdata->txn_data_offset += tdata->txns[i].size+1;
			tdata->txns[i].txn_data_hex = &((char *)tdata->local_data)[tdata->txn_data_offset];
			tdata->txn_data_offset += (tdata->txns[i].size*2)+2;
			if (tdata->txn_data_offset >= tdata->local_data_size) {
				DLOG_ERROR("Exceeded template local size with txn data!");
				return NULL;
			}
			strcpy(tdata->txns[i].txn_data_hex, s);
			hex_to_bin(s, tdata->txns[i].txn_data_binary);
			
			// tallies
			tdata->txn_total_weight+=tdata->txns[i].weight;
			tdata->txn_total_size+=tdata->txns[i].size;
			tdata->txn_total_sigops+=tdata->txns[i].sigops;
		}
	}
	
	return tdata;
}

void *datum_gateway_fallback_notifier(void *args) {
	CURL *tcurl = NULL;
	char req[512];
	char p1[72];
	p1[0] = 0;
	json_t *gbbh, *res_val;
	const char *s;
	
	tcurl = curl_easy_init();
	if (!tcurl) {
		DLOG_FATAL("Could not initialize cURL");
		panic_from_thread(__LINE__);
	}
	DLOG_DEBUG("Fallback notifier thread ready.");
	
	while(1) {
		snprintf(req, sizeof(req), "{\"jsonrpc\":\"1.0\",\"id\":\"%"PRIu64"\",\"method\":\"getbestblockhash\",\"params\":[]}", current_time_millis());
		gbbh = bitcoind_json_rpc_call(tcurl, &datum_config, req);
		if (gbbh) {
			res_val = json_object_get(gbbh, "result");
			if (!res_val) {
				DLOG_ERROR("ERROR: Could not decode getbestblockhash result!");
			} else {
				s = json_string_value(res_val);
				if (s) {
					if (strlen(s) == 64) {
						if (p1[0] == 0) {
							strncpy(p1,s,70);
						} else {
							if (strcmp(s, p1) != 0) {
								// new block?!?!?!
								datum_blocktemplates_notifynew(s, 0, "fallback");
								strncpy(p1,s,70);
							}
						}
					}
				}
			}
			json_decref(gbbh);
			gbbh = NULL;
		}
		sleep(1);
	}
}

void *datum_gateway_template_thread(void *args) {
	CURL *tcurl = NULL;
	json_t *gbt = NULL, *res_val;
	uint64_t i = 0;
	char gbt_req[1024];
	int j;
	T_DATUM_TEMPLATE_DATA *t;
	bool was_notified = false;
	uint64_t last_block_change = 0;
	pthread_t pthread_datum_gateway_fallback_notifier;
	uint64_t notify_us = 0;
	
	tcurl = curl_easy_init();
	if (!tcurl) {
		DLOG_FATAL("Could not initialize cURL");
		panic_from_thread(__LINE__);
	}
	
	if (datum_template_init() < 1) {
		DLOG_FATAL("Couldn't setup template processor.");
		panic_from_thread(__LINE__);
	}
	
	{
		unsigned char dummy[64];
		if (!addr_2_output_script(datum_config.mining_pool_address, &dummy[0], 64)) {
			if (datum_config.api_modify_conf) {
				DLOG_ERROR("Could not generate output script for pool addr! Perhaps invalid? Configure via API/dashboard.");
			} else {
				DLOG_FATAL("Could not generate output script for pool addr! Perhaps invalid? This is bad.");
				panic_from_thread(__LINE__);
			}
		}
		while (!addr_2_output_script(datum_config.mining_pool_address, &dummy[0], 64)) {
			usleep(50000);
		}
	}
	
	if (datum_config.bitcoind_notify_fallback) {
		// start getbestblockhash poller thread as a backup for notifications
		DLOG_DEBUG("Starting fallback block notifier");
		datum_thread_create(&pthread_datum_gateway_fallback_notifier, datum_gateway_fallback_notifier, NULL);
	}
	
	DLOG_DEBUG("Template fetcher thread ready.");
	
	char p1[72];
	p1[0] = 0;
	
	while(1) {
		i++;
		
		if (templates_wake_fd >= 0) {
			uint64_t n;
			while (read(templates_wake_fd, &n, sizeof(n)) == (ssize_t)sizeof(n));
		}
		
		// fetch latest template
		snprintf(gbt_req, sizeof(gbt_req), "{\"method\":\"getblocktemplate\",\"params\":[{\"rules\":[\"segwit\",\"blake2b\"]}],\"id\":%"PRIu64"}",(uint64_t)((uint64_t)time(NULL)<<(uint64_t)8)|(uint64_t)(i&255));
		gbt = bitcoind_json_rpc_call(tcurl, &datum_config, gbt_req);
		
		if (!gbt) {
			datum_blocktemplates_error = "Could not fetch new template!";
			DLOG_ERROR("Could not fetch new template from %s!", datum_config.bitcoind_rpcurl);
			sleep(1);
			continue;
		} else {
			res_val = json_object_get(gbt, "result");
			if (!res_val) {
				datum_blocktemplates_error = "Could not decode GBT result!";
				DLOG_ERROR("%s", datum_blocktemplates_error);
			} else {
				DLOG_DEBUG("DEBUG: calling datum_gbt_parser (new=%d)", was_notified?1:0);
				t = datum_gbt_parser(res_val);
				if (t && !datum_blocktemplates_abw_ready(t,
					datum_protocol_is_active(),
					datum_protocol_abw_required())) {
					DLOG_DEBUG("Retaining current work until an anti-withholding assignment is active");
					t = NULL;
				}
				
				if (t) {
					datum_blocktemplates_error = NULL;
					DLOG_DEBUG("height: %lu / value: %"PRIu64, (unsigned long)t->height, t->coinbasevalue);
					DLOG_DEBUG("--- prevhash: %s", t->previousblockhash);
					DLOG_DEBUG("--- txn_count: %u / sigops: %u / weight: %u / size: %u", t->txn_count, t->txn_total_sigops, t->txn_total_weight, t->txn_total_size);
					
					// If the previous block hash changed, or work is no longer valid, we should push clean work
					const bool new_block = strcmp(t->previousblockhash, p1);
					if (new_block || notify_othercause) {
						notify_othercause = 0;
						bool held = false;
						if (new_block && datum_config.datum_coinbaser_reuse && datum_protocol_is_active()) {
							pthread_mutex_lock(&pool_tip_lock);
							held = new_notify_source && strcmp(new_notify_source, "prime") != 0 && !prime_since_block;
							if (held) {
								memcpy(pool_tip_hash, t->previousblockhash_bin, 32);
								atomic_store(&pool_tip_acked, false);
							}
							if (new_block) prime_since_block = false;
							pthread_mutex_unlock(&pool_tip_lock);
						} else if (new_block && !datum_protocol_is_active()) {
							pthread_mutex_lock(&pool_tip_lock);
							prime_since_block = false;
							pthread_mutex_unlock(&pool_tip_lock);
						}
						if (notify_log_pending || notify_released) datum_blocktemplates_log_notify(held ? " + HOLD" : (notify_released ? " + RELEASE" : NULL));
						update_stratum_job(t,true,JOB_STATE_EMPTY_PLUS);
						if (new_block) {
							last_block_change = current_time_millis();
							strcpy(p1, t->previousblockhash);
							was_notified = false;
							DLOG_INFO("NEW NETWORK BLOCK%s: %s (%lu)", held ? " + HOLD" : "", t->previousblockhash, (unsigned long)t->height);
						} else {
							DLOG_DEBUG("Urgent work update triggered");
						}
						
						// wait for the empties to complete
						DLOG_DEBUG("Waiting on empty work send completion...");
						if (empty_done_fd >= 0) {
							struct pollfd pfd = { .fd = empty_done_fd, .events = POLLIN };
							uint64_t wait_end = monotonic_time_millis() + 4000;
							int pr, left = 4000;
							while ((pr = poll(&pfd, 1, left)) < 0 && errno == EINTR) {
								uint64_t now = monotonic_time_millis();
								if (now >= wait_end) { pr = 0; break; }
								left = (int)(wait_end - now);
							}
							if (pr == 0) DLOG_ERROR("Empty-done wait timed out after 4 s; empty sends did not complete");
							uint64_t n;
							while (read(empty_done_fd, &n, sizeof(n)) == (ssize_t)sizeof(n));
						} else {
							for (j = 0; j < 4000; j++) {
								if (stratum_latest_empty_check_ready_for_full()) break;
								usleep(1001);
							}
						}
						if (!stratum_latest_empty_check_ready_for_full()) {
							DLOG_WARN("Empty sends not confirmed after wake");
						}
						DLOG_DEBUG("Empty sends done!");
						
						// use this template to setup for a coinbaser wait job while the empty + full w/blank jobs are blasted
						// then this job will get blasted when its ready.
						i = datum_stratum_v1_global_subscriber_count();
						update_stratum_job(t,false,JOB_STATE_FULL_PRIORITY_WAIT_COINBASER);
						{
							const T_DATUM_STRATUM_JOB *pj = global_cur_stratum_jobs[global_latest_stratum_job_index];
							DLOG_INFO("Updating priority %s job: %.8f BTC,%4lu txns,%7lu bytes, %llu client%s (%lu)", datum_stratum_work_kind(pj), (double)t->coinbasevalue / (double)100000000.0, (unsigned long)t->txn_count, (unsigned long)t->txn_total_size, (unsigned long long)i, (i!=1)?"s":"", (unsigned long)t->height);
						}
					} else {
						if (was_notified) {
							if (notify_log_pending) datum_blocktemplates_log_notify(NULL);
							// we got a notification of a new block, but there doesn't seem to actually be a new block.
							// we should quickly check again instead of actually updating the stratum job
							
							pthread_mutex_lock(&new_notify_lock);
							if ((new_notify_blockhash[0] > 0) && (!strcmp(t->previousblockhash,(char *)new_notify_blockhash))) {
								// we got notified for work we already knew about
								if (new_notify_height <= 0) {
									was_notified = false;
									notify_us = 0;
								} else {
									if (new_notify_height == t->height) {
										was_notified = false;
										notify_us = 0;
									}
								}
							}
							if (!was_notified) {
								DLOG_DEBUG("Multi notified for block we knew details about. (%s)", new_notify_blockhash);
							} else {
								DLOG_DEBUG("Notified, however new = %s, t->previousblockhash = %s, t->height = %lu, new_notify_height = %d", new_notify_blockhash, t->previousblockhash, (unsigned long)t->height, new_notify_height);
								
								// Sometimes we call GBT before we get the signal from a blocknotify.  It's a bit of a race condition.
								// Instead of freaking out, we'll just ignore things when we get a signal that results in the same block if it was
								// within 2.5s of a previous block change.
								// absolute worst case scenario here is that there's a reverse race condition of some kind where we get our notify early and GBT is still
								// returning the old block data... then we'd be one work change delay behind things.
								// that shouldn't be possible, though, if the notify comes from the same bitcoind that we're getting our templates from
								if ((current_time_millis()-2500) < last_block_change) {
									DLOG_DEBUG("This is probably a duplicate signal, since we just changed blocks less than 2.5s ago");
									was_notified = false;
								}
								
								if (((t->height < 800000) || (t->height > 2980000)) && (new_notify_blockhash[0] == 'T')) { // some hardcoded guardrails that should last for quite some time for testnet3 and testnet4
									DLOG_DEBUG("DEBUG: TESTNET FAST FORWARD HACK!!!");
									
									// set diff 1
									strcpy(t->bits, "1d00ffff");
									for(j=0;j<4;j++) {
										t->bits_bin[3-j] = hex2bin_uchar(&t->bits[j<<1]);
									}
									t->bits_uint = upk_u32le(t->bits_bin, 0);
									nbits_to_target(t->bits_uint, t->block_target);
									// ff 20 min
									if (new_notify_height > t->curtime) {
										t->curtime = new_notify_height;
										new_notify_height = -1;
									} else {
										t->curtime += 1200;
									}
									
									DLOG_DEBUG("t->curtime = %llu", (unsigned long long)t->curtime);
									
									update_stratum_job(t,true,JOB_STATE_FULL_PRIORITY_WAIT_COINBASER);
									new_notify_blockhash[0] = 0;
									was_notified = false;
								}
							}
							pthread_mutex_unlock(&new_notify_lock);
						// Gated early bailout, prevents edge case of a very late prime having a standard job created which will make reject shares.
						} else if (!atomic_load(&pool_tip_acked) && datum_protocol_is_active()) { DLOG_INFO("Holding standard job: waiting for prime notification of this tip");
						} else {
							const T_DATUM_STRATUM_JOB *prev = global_cur_stratum_jobs[global_latest_stratum_job_index];
							if (!atomic_load(&notify_refresh) && prev && (current_time_millis() - prev->tsms) < 30000 &&
							    memcmp(prev->prevhash_bin, t->previousblockhash_bin, 32) == 0 &&
							    prev->coinbase_value == t->coinbasevalue &&
							    datum_stratum_drop_if_identical(t)) {
								DLOG_DEBUG("Skipping standard job update; recent identical job still active");
								// fall through to the wait at the bottom;
							} else {
								i = datum_stratum_v1_global_subscriber_count();
								const bool refresh = datum_blocktemplates_take_refresh();
								const bool split_held = refresh && datum_protocol_coinbaser_have_saved();
								update_stratum_job(t,false,split_held ? JOB_STATE_FULL_PRIORITY_WAIT_COINBASER : JOB_STATE_FULL_NORMAL_WAIT_COINBASER);
								pthread_mutex_lock(&pool_tip_lock);
								prime_since_block = false;
								pthread_mutex_unlock(&pool_tip_lock);
								const T_DATUM_STRATUM_JOB *sj = global_cur_stratum_jobs[global_latest_stratum_job_index];
								DLOG_INFO("Updating standard %s job: %.8f BTC,%4lu txns,%7lu bytes, %llu client%s (%lu)", datum_stratum_work_kind(sj), (double)t->coinbasevalue / (double)100000000.0, (unsigned long)t->txn_count, (unsigned long)t->txn_total_size, (unsigned long long)i, (i!=1)?"s":"", (unsigned long)t->height);
#ifdef DATUM_FASTWAIT_TRACE
								fw_stamp(&fw_trace.updating);
#endif
							}
						}
					}
				}
			}
			json_decref(gbt);
		}
		gbt = NULL;
		
		if ((!was_notified) || (new_notify || new_notify_threadsafe)) {
			if (!(new_notify || new_notify_threadsafe || atomic_load(&notify_refresh))) {
				int timeout_ms = datum_config.bitcoind_work_update_seconds * 1000;
				if (templates_wake_fd >= 0) {
					struct pollfd pfd = { .fd = templates_wake_fd, .events = POLLIN };
					int pr = poll(&pfd, 1, timeout_ms);
					if (pr > 0 && (pfd.revents & POLLIN)) {
						uint64_t n;
						while (read(templates_wake_fd, &n, sizeof(n)) == (ssize_t)sizeof(n));
					}
				} else {
					for (int k = 0; k < (((uint64_t)datum_config.bitcoind_work_update_seconds * 1000000ull) / 2500ull); k++) {
						usleep(2500);
						if (atomic_load(&notify_refresh) || new_notify || new_notify_threadsafe) break;
					}
				}
			}
			if (atomic_load(&notify_refresh) && !(new_notify || new_notify_threadsafe)) {
				if (!t || (!atomic_load(&pool_tip_acked) && datum_protocol_is_active())) {
					datum_blocktemplates_take_refresh();
				}
			} else if (new_notify || new_notify_threadsafe) {
				new_notify = 0;
				new_notify_threadsafe = 0;
				was_notified = 1;
				notify_us = current_time_micros();
				if (notify_released) datum_blocktemplates_log_notify(" + RELEASE");
				else notify_log_pending = true;
			}
		} else {
			if (atomic_load(&notify_refresh)) {
				was_notified = false;
				notify_us = 0;
				continue;
			}
			uint64_t now = current_time_micros();
			uint64_t elapsed = (notify_us && now > notify_us) ? (now - notify_us) : 0;
			int remain_ms = (elapsed >= 4000000ull) ? 0 : (int)((4000000ull - elapsed) / 1000ull);
			if (remain_ms <= 0) {
				DLOG_WARN("We received a new block notification, however after 4 seconds we did not see a new block.");
				was_notified = false;
				notify_us = 0;
			} else {
				int step = remain_ms > 250 ? 250 : remain_ms;
				if (templates_wake_fd >= 0) {
					struct pollfd pfd = { .fd = templates_wake_fd, .events = POLLIN };
					int pr = poll(&pfd, 1, step);
					if (pr > 0 && (pfd.revents & POLLIN)) {
						uint64_t n;
						while (read(templates_wake_fd, &n, sizeof(n)) == (ssize_t)sizeof(n));
					}
				}
				else usleep(step * 1000);
			}
		}
	}
	// this thread is never intended to exit unless the application dies
	
	// TODO: Clean things up
}
