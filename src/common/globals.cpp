#include "common/types.h"
#include "net/limiter.h"
#include "net/proxy.h"
#include "net/warp.h"
#include "scrape/queue.h"

// One translation unit owns the globals, so construction order is fixed:
// CFG first, then everything that reads it.
Config CFG;
Stats STATS;
ProxyPool PROXIES;
Limiter LIMITER(CFG.rps);
JobQueue QUEUE;
WarpManager WARP;
