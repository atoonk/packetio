#include "shim.h"

/* On x86 DPDK's headers inline SSSE3 and RTM intrinsics -- rte_memcpy uses
 * _mm_alignr_epi8, rte_rtm uses _xbegin -- and pkg-config asks for
 * "-march=corei7 -mrtm" to compile them. cgo refuses to pass -m flags through,
 * so the target is set here, on the one translation unit that includes DPDK.
 * Without it the build fails on "inlining failed in call to always_inline
 * _mm_alignr_epi8: target specific option mismatch".
 *
 * aarch64 needs none of this: the NEON that DPDK's arm64 rte_memcpy uses is in
 * the baseline architecture, and there is no transactional-memory header to
 * satisfy. The pragma names x86 features, so it has to be kept away from a
 * compiler that has never heard of them. */
#ifdef __x86_64__
#pragma GCC target("ssse3,sse4.2,rtm")
#endif

#include <rte_config.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_errno.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_memzone.h>
#include <rte_memory.h>
#include <rte_malloc.h>
#include <rte_dev.h>
#include <rte_devargs.h>
#include <rte_flow.h>
#include <rte_log.h>
#include <rte_version.h>

#include <errno.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include "pool.h"

/* Everything the Go side indexes by hand depends on these. */
_Static_assert(sizeof(struct rte_mbuf) == 128, "rte_mbuf is not 128 bytes");
_Static_assert(RTE_IOVA_IN_MBUF == 1, "buf_iova is not in the mbuf");
_Static_assert(RTE_PKTMBUF_HEADROOM == 128, "the headroom is not 128 bytes");

static int failf(char *err, size_t errlen, const char *fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(err, errlen, fmt, ap);
	va_end(ap);
	return -1;
}

/* ------------------------------------------------------------- the mempool */

/* The ops the driver calls. They move mbuf addresses between the two arrays
 * packetio owns; there is no other pool behind them. */

static int pio_mp_alloc(struct rte_mempool *mp)
{
	return mp->pool_config == NULL ? -EINVAL : 0;
}

static void pio_mp_free(struct rte_mempool *mp) { (void)mp; }

/* a+b, or as much as there is: a count of what was lost must not come back to zero. */
static inline uint32_t pio_add_sat(uint32_t a, uint32_t b)
{
	return a + b < a ? UINT32_MAX : a + b;
}

static int pio_mp_enqueue(struct rte_mempool *mp, void *const *obj, unsigned n)
{
	if (pio_is_arena(mp))
		return pio_arena_enqueue(mp, obj, n);

	struct pio_pool *p = mp->pool_config;
	struct pio_ring *r = &p->returned;
	uint64_t *buf = r->buf;
	const uint32_t mask = r->mask, tail = r->tail;
	const uint32_t room = mask + 1 - (tail - __atomic_load_n(&r->head, __ATOMIC_ACQUIRE));
	const unsigned take = RTE_MIN(n, room);
	unsigned i;

	for (i = 0; i < take; i++)
		buf[(tail + i) & mask] = (uint64_t)(uintptr_t)obj[i];
	/* The driver has freed more than it had. The queue ends when it sees this, and it
	 * looks after it has read tail, so this goes first. */
	if (unlikely(take < n))
		__atomic_store_n(&r->lost, pio_add_sat(r->lost, n - take), __ATOMIC_RELAXED);
	/* After the addresses: virtio-user frees from another thread when it reconnects. */
	__atomic_store_n(&r->tail, tail + take, __ATOMIC_RELEASE);
	return unlikely(take < n) ? -ENOBUFS : 0;
}

/* The buffers are made ready here rather than when Go posts them: the driver
 * reads and writes the same mbufs next. */
static int pio_mp_dequeue(struct rte_mempool *mp, void **obj, unsigned n)
{
	if (pio_is_arena(mp))
		return pio_arena_dequeue(mp, obj, n);

	struct pio_pool *p = mp->pool_config;
	struct pio_ring *r = &p->supply;
	const uint64_t *buf = r->buf;
	const uint32_t mask = r->mask, head = r->head;
	unsigned i;

	/* All or nothing, as the mempool API promises the driver. */
	if (__atomic_load_n(&r->tail, __ATOMIC_ACQUIRE) - head < n) {
		__atomic_fetch_add(&p->empty, 1, __ATOMIC_RELAXED);
		return -ENOENT;
	}
	for (i = 0; i < n; i++) {
		struct rte_mbuf *m = (struct rte_mbuf *)(uintptr_t)buf[(head + i) & mask];

		pio_rx_reset(m, mp);
		obj[i] = m;
	}
	__atomic_store_n(&r->head, head + n, __ATOMIC_RELEASE);
	return 0;
}

int pio_mempool_take(uint64_t mp, uint64_t *out, uint32_t n)
{
	return rte_mempool_get_bulk((struct rte_mempool *)(uintptr_t)mp, (void **)out, n);
}

int pio_mempool_give(uint64_t mp, const uint64_t *in, uint32_t n)
{
	return rte_mempool_ops_enqueue_bulk((struct rte_mempool *)(uintptr_t)mp, (void *const *)in, n);
}

/* Any thread may ask, while both ends move. The end that is read last can be ahead by
 * then, but not behind, so the number is never below zero, and it is cut to the size. */
static unsigned pio_mp_get_count(const struct rte_mempool *mp)
{
	if (pio_is_arena(mp))
		return pio_arena_level(mp->pool_config);

	const struct pio_ring *r = &((const struct pio_pool *)mp->pool_config)->supply;
	const uint32_t head = __atomic_load_n(&r->head, __ATOMIC_ACQUIRE);
	const uint32_t tail = __atomic_load_n(&r->tail, __ATOMIC_ACQUIRE);

	return RTE_MIN(tail - head, r->mask + 1);
}

/* Places the objects of one chunk. The library's own function moves an object
 * that would cross a page to the next one, which leaves frames that are not
 * evenly spaced. An object of a power of two fits in a page or starts on one, so
 * those are left to it. Others go end to end: the chunk is one run of addresses to the NIC as
 * well, however many pages it covers. pio_mempool_check looks at the result. */
static int pio_mp_populate(struct rte_mempool *mp, unsigned max_objs, void *vaddr,
			   rte_iova_t iova, size_t len,
			   rte_mempool_populate_obj_cb_t *obj_cb, void *arg)
{
	const size_t stride = (size_t)mp->header_size + mp->elt_size + mp->trailer_size;
	size_t off = 0;
	unsigned i;

	if ((stride & (stride - 1)) == 0)
		return rte_mempool_op_populate_default(mp, max_objs, vaddr, iova, len,
						       obj_cb, arg);
	for (i = 0; i < max_objs && len - off >= stride; i++, off += stride) {
		void *obj = (char *)vaddr + off + mp->header_size;

		obj_cb(mp, arg, obj, iova == RTE_BAD_IOVA ? RTE_BAD_IOVA :
							    iova + off + mp->header_size);
		rte_mempool_ops_enqueue_bulk(mp, &obj, 1);
	}
	return i;
}

static struct rte_mempool_ops pio_mp_ops = {
	.name = "packetio",
	.alloc = pio_mp_alloc,
	.free = pio_mp_free,
	.enqueue = pio_mp_enqueue,
	.dequeue = pio_mp_dequeue,
	.get_count = pio_mp_get_count,
	.populate = pio_mp_populate,
};
RTE_MEMPOOL_REGISTER_OPS(pio_mp_ops);

static int ring_init(struct pio_ring *r, uint32_t size, int socket)
{
	r->buf = rte_zmalloc_socket(NULL, (size_t)size * sizeof(uint64_t),
				    RTE_CACHE_LINE_SIZE, socket);
	if (!r->buf)
		return -1;
	r->mask = size - 1;
	r->head = r->tail = 0;
	return 0;
}

/* What pio_mempool_check compares the mbufs of a mempool with. */
struct layout_check {
	uintptr_t vaddr;    /* where the first object was to go */
	size_t stride;      /* from one object to the next */
	uint32_t room;      /* the data buffer of each */
	uint64_t page;      /* the page size the region was populated with */
	uint32_t n;         /* objects in the pool */
	uint32_t bad;       /* index of the first object that failed, plus one */
	const char *what;   /* what is wrong with it: is and want say how */
	uint64_t is, want;
};

static void refuse(struct layout_check *c, unsigned idx, const char *what, uint64_t is,
		   uint64_t want)
{
	c->bad = idx + 1;
	c->what = what;
	c->is = is;
	c->want = want;
}

static void check_object(struct rte_mempool *mp, void *arg, void *obj, unsigned idx)
{
	struct layout_check *c = arg;
	struct rte_mbuf *m = obj;
	uintptr_t object = c->vaddr + idx * c->stride, buf = (uintptr_t)m->buf_addr, at, end;

	if (c->bad)
		return;
	if ((uintptr_t)obj != object + mp->header_size) {
		refuse(c, idx, "the mbuf is at", (uintptr_t)obj, object + mp->header_size);
		return;
	}
	if (buf != (uintptr_t)(m + 1)) {
		refuse(c, idx, "the buffer is at", buf, (uintptr_t)(m + 1));
		return;
	}
	if (m->buf_len != c->room) {
		refuse(c, idx, "the buffer's length is", m->buf_len, c->room);
		return;
	}
	/* An object of a power of two fits in a page or starts on one, and within
	 * a page an IOVA is linear: the frames at the start of a page and the last
	 * frame of the pool prove the lot. Each look is a read of /proc/self/pagemap in PA mode. */
	if ((c->stride & (c->stride - 1)) == 0) {
		if ((object & (c->page - 1)) != 0 && idx != c->n - 1)
			return;
		if (rte_mem_virt2iova(m->buf_addr) != m->buf_iova)
			refuse(c, idx, "the NIC's address for the buffer is", m->buf_iova,
			       rte_mem_virt2iova(m->buf_addr));
		return;
	}
	/* Any other object may cross one, and the NIC takes the buffer as one run:
	 * look at both ends of every buffer and at each page it enters. */
	end = buf + c->room - 1;
	for (at = buf;; at = RTE_MIN(RTE_ALIGN_FLOOR(at, c->page) + c->page, end)) {
		if (rte_mem_virt2iova((void *)at) != m->buf_iova + (at - buf)) {
			refuse(c, idx, "the NIC's address inside the buffer is",
			       m->buf_iova + (at - buf), rte_mem_virt2iova((void *)at));
			return;
		}
		if (at == end)
			return;
	}
}

int pio_mempool_check(void *mp_, void *vaddr, uint64_t page_size, uint32_t n, uint32_t stride,
		      uint32_t room, char *err, size_t errlen)
{
	struct rte_mempool *mp = mp_;
	struct layout_check c = {
		.vaddr = (uintptr_t)vaddr, .stride = stride, .room = room,
		.page = page_size, .n = n,
	};
	uint32_t seen = rte_mempool_obj_iter(mp, check_object, &c);

	if (seen != n)
		return failf(err, errlen, "%s holds %u frames and not %u", mp->name, seen, n);
	if (c.bad)
		return failf(err, errlen, "%s, frame %u: %s %#" PRIx64 " and not %#" PRIx64
			     " (IOVA mode %s, %" PRIu64 "-byte pages); refusing to run with memory "
			     "that is not laid out as this process and the NIC both expect",
			     mp->name, c.bad - 1, c.what, c.is, c.want,
			     rte_eal_iova_mode() == RTE_IOVA_PA ? "PA" : "VA", page_size);
	return 0;
}

int pio_mempool_build(const char *name, void *vaddr, uint64_t page_size, uint32_t n, uint32_t stride,
		      uint32_t room, int socket, int arena, void *config,
		      struct rte_mempool **mp_out, char *err, size_t errlen)
{
	struct rte_mempool *mp;
	struct rte_pktmbuf_pool_private priv;
	uint32_t elt_size;
	int rc;

	/* One object per frame: the mempool's own object header, then the mbuf,
	 * then the data buffer, then whatever the stride adds, which the driver
	 * never hears of: it is told of room bytes and no more.
	 *
	 * RTE_MEMPOOL_F_NO_SPREAD is not optional, whichever layout this is.
	 * Without it the library adds padding of its own choice between objects,
	 * to stripe them across memory channels, and an object stops being
	 * exactly one stride.
	 *
	 * The header is PIO_OBJ_HEADER rather than RTE_MEMPOOL_HEADER_SIZE,
	 * which is the size of the mempool struct and not of an object header.
	 * Using it put 4 KiB between objects and fitted 511 of 1024 frames.
	 * What the library actually chose is for the caller to check, with
	 * pio_mempool_check and pio_mempool_layout. */
	if (stride < PIO_OBJ_HEADER + sizeof(struct rte_mbuf) + room || room > UINT16_MAX)
		return failf(err, errlen, "a buffer of %u bytes in a frame of %u", room, stride);
	elt_size = stride - PIO_OBJ_HEADER;
	mp = rte_mempool_create_empty(name, n, elt_size, 0,
				      sizeof(struct rte_pktmbuf_pool_private),
				      socket, RTE_MEMPOOL_F_NO_SPREAD);
	if (!mp)
		return failf(err, errlen, "rte_mempool_create_empty(%s): %s", name,
			     rte_strerror(rte_errno));
	if (mp->header_size != PIO_OBJ_HEADER || mp->trailer_size != 0) {
		uint32_t h = mp->header_size, t = mp->trailer_size;
		rte_mempool_free(mp);
		return failf(err, errlen, "this DPDK puts %u bytes in front of a mempool object and "
			     "%u behind it; this backend's frame layout needs %d and 0",
			     h, t, PIO_OBJ_HEADER);
	}
	rc = rte_mempool_set_ops_byname(mp, "packetio", config);
	if (rc != 0) {
		rte_mempool_free(mp);
		return failf(err, errlen, "set_ops_byname(packetio): %d", rc);
	}
	if (arena)
		mp->pool_data = config; /* for pio_is_arena */
	memset(&priv, 0, sizeof(priv));
	priv.mbuf_data_room_size = (uint16_t)room;
	priv.mbuf_priv_size = 0;
	rte_pktmbuf_pool_init(mp, &priv);

	/* Populate by virtual address, a page at a time. The library asks the
	 * environment what each page's IOVA is and hands the mempool one chunk
	 * per run of contiguous ones: a single chunk where IOVA is VA, and as
	 * many as the pages need where the NIC uses physical addresses, which
	 * is what an EC2 instance with no IOMMU does. The one thing the frames
	 * need from the memzone is to be contiguous in this process's address
	 * space, and that a memzone always is.
	 *
	 * This used to be rte_mempool_populate_iova with the region's virtual
	 * address passed as its IOVA. Every mbuf then carried a VA where the NIC
	 * expected an address it could DMA to -- right by coincidence wherever
	 * IOVA is VA, and on an ENA in PA mode a card writing zero-length
	 * silence into the wrong physical pages. */
	rc = rte_mempool_populate_virt(mp, vaddr, (size_t)n * stride, (size_t)page_size,
				       NULL, NULL);
	if (rc < 0) {
		rte_mempool_free(mp);
		return failf(err, errlen, "rte_mempool_populate_virt(%s): %d (%s)", name, rc,
			     rte_strerror(-rc));
	}
	if ((uint32_t)rc != n) {
		rte_mempool_free(mp);
		return failf(err, errlen, "%s took %d objects of the %u it was given room for: "
			     "a frame straddles a %" PRIu64 "-byte page", name, rc, n, page_size);
	}
	/* Bind every mbuf to the data buffer that follows it, once and for all. */
	rte_mempool_obj_iter(mp, rte_pktmbuf_init, NULL);
	*mp_out = mp;
	return 0;
}

int pio_mempool_new(const char *name, void *vaddr, uint64_t page_size, uint32_t n,
		    uint32_t stride, uint32_t room, uint32_t ring_size, int socket,
		    void **mp_out, struct pio_pool **pool_out, char *err, size_t errlen)
{
	struct rte_mempool *mp;
	struct pio_pool *pool;

	if (ring_size == 0 || (ring_size & (ring_size - 1)))
		return failf(err, errlen, "a ring of %u entries, which must be a power of two",
			     ring_size);

	pool = rte_zmalloc_socket(NULL, sizeof(*pool), RTE_CACHE_LINE_SIZE, socket);
	if (!pool)
		return failf(err, errlen, "allocating the pool arrays");
	if (ring_init(&pool->supply, ring_size, socket) != 0 ||
	    ring_init(&pool->returned, ring_size, socket) != 0) {
		pio_mempool_free(NULL, pool);
		return failf(err, errlen, "allocating the ring buffers");
	}

	if (pio_mempool_build(name, vaddr, page_size, n, stride, room, socket, 0, pool,
			      &mp, err, errlen) != 0) {
		pio_mempool_free(NULL, pool);
		return -1;
	}

	/* Populate handed every object to our enqueue, so they are all sitting
	 * in the returned ring. The caller's free list already accounts for
	 * every frame, so drop them rather than counting them twice. */
	pool->returned.head = pool->returned.tail = 0;

	*mp_out = mp;
	*pool_out = pool;
	return 0;
}

int pio_mempool_free(void *mp, struct pio_pool *pool)
{
	if (mp)
		rte_mempool_free(mp);
	if (pool) {
		rte_free(pool->supply.buf);
		rte_free(pool->returned.buf);
		rte_free(pool);
	}
	return 0;
}

void pio_mempool_layout(void *mp_, uint32_t *header, uint32_t *elt, uint32_t *trailer)
{
	struct rte_mempool *mp = mp_;
	*header = mp->header_size;
	*elt = mp->elt_size;
	*trailer = mp->trailer_size;
}

/* --------------------------------------------------------- the environment */

int pio_eal_init(char **argv, int argc, char *err, size_t errlen)
{
	if (rte_eal_init(argc, argv) < 0)
		return failf(err, errlen, "rte_eal_init: %s", rte_strerror(rte_errno));
	return 0;
}

/* pio_log_open points the EAL's log stream at a pipe and hands back the read
 * end. Without it a refusal from a driver is lost to stderr and the caller is
 * left with a bare errno. */
int pio_log_open(char *err, size_t errlen)
{
	int fds[2];
	FILE *w;

	if (pipe(fds) != 0)
		return failf(err, errlen, "pipe for the EAL log: %s", strerror(errno));
	w = fdopen(fds[1], "w");
	if (!w) {
		close(fds[0]);
		close(fds[1]);
		return failf(err, errlen, "fdopen for the EAL log: %s", strerror(errno));
	}
	setvbuf(w, NULL, _IOLBF, 0);
	if (rte_openlog_stream(w) != 0) {
		fclose(w);
		close(fds[0]);
		return failf(err, errlen, "rte_openlog_stream");
	}
	return fds[0];
}

int pio_probe(const char *devargs, uint16_t *port, char *err, size_t errlen)
{
	uint16_t p;
	int rc, found = 0;

	/* Which port a probe created is not reported, so the set is compared
	 * before and after. RTE_ETH_FOREACH_DEV skips ports that are not owned
	 * and not started, which is exactly the new one. */
	uint64_t before = 0;
	RTE_ETH_FOREACH_DEV(p) before |= 1ULL << p;

	rc = rte_dev_probe(devargs);
	if (rc < 0)
		return failf(err, errlen, "probing %s: %d (%s)", devargs, rc,
			     rc == -EEXIST ? "already probed" : rte_strerror(-rc));

	RTE_ETH_FOREACH_DEV(p) {
		if (!(before & (1ULL << p))) {
			*port = p;
			found = 1;
			break;
		}
	}
	if (!found)
		return failf(err, errlen, "%s probed but produced no ethernet port", devargs);
	return 0;
}

int pio_made_of_others(char *name, size_t len)
{
	struct rte_eth_dev_info info;
	uint16_t p;

	RTE_ETH_FOREACH_DEV(p) {
		if (rte_eth_dev_info_get(p, &info) != 0 || !info.driver_name)
			continue;
		if (strcmp(info.driver_name, "net_bonding") != 0 && strcmp(info.driver_name, "net_failsafe") != 0)
			continue;
		snprintf(name, len, "%s", info.device ? rte_dev_name(info.device) : info.driver_name);
		return p;
	}
	return -1;
}

int pio_find_port(const char *devargs, uint16_t *port)
{
	struct rte_eth_dev_info info;
	uint16_t p;
	size_t n;
	const char *comma = strchr(devargs, ',');

	/* Devargs may carry driver arguments after a comma; the device's own
	 * name is the part before it. */
	n = comma ? (size_t)(comma - devargs) : strlen(devargs);

	RTE_ETH_FOREACH_DEV(p) {
		const char *dn;

		/* struct rte_device is opaque to anything outside a driver, so the
		 * name comes from the accessor rather than the field. */
		if (rte_eth_dev_info_get(p, &info) != 0 || !info.device)
			continue;
		dn = rte_dev_name(info.device);
		if (dn && strlen(dn) == n && strncmp(dn, devargs, n) == 0) {
			*port = p;
			return 0;
		}
	}
	return -1;
}

void *pio_dev_handle(uint16_t port)
{
	struct rte_eth_dev_info info;

	if (rte_eth_dev_info_get(port, &info) != 0)
		return NULL;
	return info.device;
}

int pio_remove(void *dev, char *err, size_t errlen)
{
	int rc;

	if (!dev)
		return 0;
	rc = rte_dev_remove(dev);
	if (rc < 0 && rc != -ENOENT)
		return failf(err, errlen, "detaching the device: %d (%s)", rc, rte_strerror(-rc));
	return 0;
}

int pio_socket_id(uint16_t port)
{
	int s = rte_eth_dev_socket_id(port);
	return s < 0 ? SOCKET_ID_ANY : s;
}

int pio_iova_mode(void) { return (int)rte_eal_iova_mode(); }

int pio_dev_info(uint16_t port, struct pio_dev_info *out, char *err, size_t errlen)
{
	struct rte_eth_dev_info info;
	struct rte_ether_addr mac;

	memset(out, 0, sizeof(*out));
	if (rte_eth_dev_info_get(port, &info) != 0)
		return failf(err, errlen, "rte_eth_dev_info_get(%u)", port);

	snprintf(out->driver, sizeof(out->driver), "%s",
		 info.driver_name ? info.driver_name : "unknown");
	const struct rte_devargs *da = info.device ? rte_dev_devargs(info.device) : NULL;
	if (da != NULL && da->args != NULL)
		snprintf(out->args, sizeof(out->args), "%s", da->args);
	out->socket = pio_socket_id(port);
	out->max_rx_queues = info.max_rx_queues;
	out->max_tx_queues = info.max_tx_queues;
	out->min_rx_bufsize = info.min_rx_bufsize;
	out->max_rx_pktlen = info.max_rx_pktlen;
	out->rx_offload_capa = info.rx_offload_capa;
	out->tx_offload_capa = info.tx_offload_capa;
	out->rx_desc_min = info.rx_desc_lim.nb_min;
	out->rx_desc_max = info.rx_desc_lim.nb_max;
	out->rx_desc_align = info.rx_desc_lim.nb_align;
	out->tx_desc_min = info.tx_desc_lim.nb_min;
	out->tx_desc_max = info.tx_desc_lim.nb_max;
	out->tx_desc_align = info.tx_desc_lim.nb_align;
	if (rte_eth_macaddr_get(port, &mac) == 0)
		memcpy(out->mac, mac.addr_bytes, 6);
	/* A device the kernel still has a netdev for is one this backend can
	 * share: its steering diverts traffic and the rest reaches the host.
	 * if_index is how the ethdev layer reports that. */
	out->is_bifurcated = info.if_index != 0;
	out->if_index = info.if_index;
	return 0;
}

/* -------------------------------------------------------------- the device */

int pio_configure(uint16_t port, uint16_t nrx, uint16_t ntx, uint32_t mtu,
		  uint32_t offloads, uint32_t *applied, char *err, size_t errlen)
{
	struct rte_eth_conf conf;
	struct rte_eth_dev_info info;
	int rc;

	if (rte_eth_dev_info_get(port, &info) != 0)
		return failf(err, errlen, "rte_eth_dev_info_get(%u)", port);

	memset(&conf, 0, sizeof(conf));
	conf.rxmode.mq_mode = RTE_ETH_MQ_RX_NONE;
	conf.txmode.mq_mode = RTE_ETH_MQ_TX_NONE;
	conf.rxmode.mtu = mtu;
	if (nrx > 1) {
		conf.rxmode.mq_mode = RTE_ETH_MQ_RX_RSS;
		conf.rx_adv_conf.rss_conf.rss_hf =
			(RTE_ETH_RSS_IP | RTE_ETH_RSS_UDP | RTE_ETH_RSS_TCP) &
			info.flow_type_rss_offloads;
	}
	/* Only offloads the device actually reports are asked for; anything
	 * else is refused by configure with a message about capabilities. */
	if (offloads & PIO_RX_OFFLOAD_CHECKSUM)
		conf.rxmode.offloads |= (RTE_ETH_RX_OFFLOAD_IPV4_CKSUM |
					 RTE_ETH_RX_OFFLOAD_UDP_CKSUM |
					 RTE_ETH_RX_OFFLOAD_TCP_CKSUM) &
					info.rx_offload_capa;
	if (offloads & PIO_TX_OFFLOAD_CHECKSUM)
		conf.txmode.offloads |= (RTE_ETH_TX_OFFLOAD_IPV4_CKSUM |
					 RTE_ETH_TX_OFFLOAD_UDP_CKSUM |
					 RTE_ETH_TX_OFFLOAD_TCP_CKSUM) &
					info.tx_offload_capa;
	if (offloads & PIO_TX_OFFLOAD_TSO)
		conf.txmode.offloads |= RTE_ETH_TX_OFFLOAD_TCP_TSO & info.tx_offload_capa;

	rc = rte_eth_dev_configure(port, nrx, ntx, &conf);
	if (rc != 0)
		return failf(err, errlen, "configuring port %u for %u rx and %u tx queues: %d (%s)",
			     port, nrx, ntx, rc, rte_strerror(-rc));

	/* What the device took, which is not always what was asked for: the
	 * masks above drop anything the PMD does not report. Capabilities are
	 * built from this rather than from the request, so a caller is never
	 * told a NIC computes a checksum it will not compute. Rx checksums are
	 * claimed only when all three arrived, since packetio's OptChecksumOK
	 * covers L3 and L4 together. */
	if (applied) {
		const uint64_t rxall = RTE_ETH_RX_OFFLOAD_IPV4_CKSUM |
				       RTE_ETH_RX_OFFLOAD_UDP_CKSUM |
				       RTE_ETH_RX_OFFLOAD_TCP_CKSUM;
		const uint64_t txall = RTE_ETH_TX_OFFLOAD_IPV4_CKSUM |
				       RTE_ETH_TX_OFFLOAD_UDP_CKSUM |
				       RTE_ETH_TX_OFFLOAD_TCP_CKSUM;
		*applied = 0;
		if ((conf.rxmode.offloads & rxall) == rxall)
			*applied |= PIO_RX_OFFLOAD_CHECKSUM;
		if ((conf.txmode.offloads & txall) == txall)
			*applied |= PIO_TX_OFFLOAD_CHECKSUM;
		if (conf.txmode.offloads & RTE_ETH_TX_OFFLOAD_TCP_TSO)
			*applied |= PIO_TX_OFFLOAD_TSO;
	}
	return 0;
}

int pio_rx_queue_setup(uint16_t port, uint16_t q, uint16_t desc, int socket,
		       void *mp, char *err, size_t errlen)
{
	int rc = rte_eth_rx_queue_setup(port, q, desc, socket, NULL, mp);
	if (rc != 0)
		return failf(err, errlen, "receive queue %u of %u descriptors: %d (%s)",
			     q, desc, rc, rte_strerror(-rc));
	return 0;
}

int pio_tx_queue_setup(uint16_t port, uint16_t q, uint16_t desc, int socket,
		       char *err, size_t errlen)
{
	struct rte_eth_dev_info info;
	struct rte_eth_txconf conf;
	const struct rte_eth_txconf *cp = NULL;

	/* iavf frees transmitted buffers only inside a burst, and only once
	 * fewer than tx_free_thresh descriptors are left: 32 by default, of a
	 * ring of 1024. So the ring sits full of finished frames, the queue's
	 * own count of free slots never rises above the 32 the last burst
	 * freed, and every burst is cut to 32 packets. Measured on an E810 VF,
	 * one core: 41.6 Mpps at the default, 58.7 with the threshold at half
	 * the ring, which lets a full batch through. It also halves what an
	 * idle queue holds, and that matters here because nothing can ask
	 * this driver for its frames back (see TxCleanupWorks).
	 */
	if (rte_eth_dev_info_get(port, &info) == 0 && info.driver_name &&
	    strcmp(info.driver_name, "net_iavf") == 0 && desc >= 128) {
		conf = info.default_txconf;
		conf.tx_free_thresh = desc / 2;
		cp = &conf;
	}
	/* virtio frees transmitted buffers inside a burst too, and mostly just as
	 * many as that burst has no room for. A queue offers no more packets than
	 * fit its depth, so with a ring of that depth the burst always has room
	 * and frees nothing, until one last packet frees one buffer: a full queue
	 * went on one packet at a time. With a ring 64 smaller than the depth
	 * there is a batch left to offer, and it frees a batch.
	 */
	if (rte_eth_dev_info_get(port, &info) == 0 && info.driver_name &&
	    strncmp(info.driver_name, "net_virtio", 10) == 0 && desc >= 128)
		desc -= 64;
	/* ixgbe too frees transmitted buffers only inside a burst, 32 at a time
	 * and only once fewer than tx_free_thresh descriptors are left. At its
	 * default of 32 a busy queue has room for little more than one batch of
	 * 32, so batches were cut in two (26+6, 30+2), each piece a burst of its
	 * own. Freeing one step earlier leaves room for the whole batch.
	 */
	if (cp == NULL && rte_eth_dev_info_get(port, &info) == 0 &&
	    info.driver_name && strcmp(info.driver_name, "net_ixgbe") == 0 &&
	    desc >= 128 && info.default_txconf.tx_free_thresh < 64) {
		conf = info.default_txconf;
		conf.tx_free_thresh = 64;
		cp = &conf;
	}
	int rc = rte_eth_tx_queue_setup(port, q, desc, socket, cp);
	if (rc != 0)
		return failf(err, errlen, "transmit queue %u of %u descriptors: %d (%s)",
			     q, desc, rc, rte_strerror(-rc));
	return 0;
}

int pio_start(uint16_t port, char *err, size_t errlen)
{
	int rc = rte_eth_dev_start(port);
	if (rc != 0)
		return failf(err, errlen, "starting port %u: %d (%s)", port, rc,
			     rte_strerror(-rc));
	return 0;
}

/* How often a port's number was given up, plus one. DPDK gives the number to the next
 * device that comes. */
static uint64_t lives[RTE_MAX_ETHPORTS];

static int gave_up(uint16_t port, enum rte_eth_event_type event, void *arg, void *ret)
{
	(void)event;
	(void)arg;
	(void)ret;
	__atomic_fetch_add(&lives[port], 1, __ATOMIC_RELEASE);
	return 0;
}

uint64_t pio_port_life(uint16_t port)
{
	/* Once more for the same device changes nothing. */
	if (rte_eth_dev_callback_register(port, RTE_ETH_EVENT_DESTROY, gave_up, NULL) != 0)
		return 0;
	return __atomic_load_n(&lives[port], __ATOMIC_ACQUIRE) + 1;
}

const uint64_t *pio_port_lives(uint16_t port) { return &lives[port]; }

static int is_gone(uint16_t port, uint64_t life) { return life && life != __atomic_load_n(&lives[port], __ATOMIC_ACQUIRE) + 1; }

/* i40e and ice say that a port has stopped also if the card did not stop one of its queues. They free its
 * buffers all the same, but leave the queue's state as it was. A driver that has no way to tell the state is
 * taken at its word. If it has one and it fails, nobody knows. */
static int may_have_running_queue(uint16_t port)
{
	struct rte_eth_dev_info info;
	struct rte_eth_rxq_info rx;
	struct rte_eth_txq_info tx;
	uint16_t q;
	int rc;

	if (rte_eth_dev_info_get(port, &info) != 0)
		return 1;
	for (q = 0; q < info.nb_rx_queues; q++) {
		rc = rte_eth_rx_queue_info_get(port, q, &rx);
		if (rc != -ENOTSUP && (rc != 0 || rx.queue_state == RTE_ETH_QUEUE_STATE_STARTED))
			return 1;
	}
	for (q = 0; q < info.nb_tx_queues; q++) {
		rc = rte_eth_tx_queue_info_get(port, q, &tx);
		if (rc != -ENOTSUP && (rc != 0 || tx.queue_state == RTE_ETH_QUEUE_STATE_STARTED))
			return 1;
	}
	return 0;
}

/* Only a negative return is a failure. The ethdev API documents stop and close
 * as "zero on success, negative if something went wrong", and a driver may
 * return a positive value that means nothing to us: ixgbe's close returns 1,
 * which read as an error made every Close on an Intel card fail, while mlx5
 * returns 0 and never showed it.
 *
 * A port that is not there is no failure either, unless life says that it has to be:
 * then nobody knows how it was stopped and closed. */
int pio_stop(uint16_t port, uint64_t life, char *err, size_t errlen)
{
	int rc = is_gone(port, life) ? -ENODEV : rte_eth_dev_stop(port);
	if (rc < 0 && (rc != -ENODEV || life))
		return failf(err, errlen, "stopping port %u: %d (%s)", port, rc,
			     rte_strerror(-rc));
	if (life && may_have_running_queue(port))
		return failf(err, errlen, "stopping port %u: a queue did not stop, or its state cannot be read", port);
	return 0;
}

int pio_eal_close(uint16_t port, uint64_t life, char *err, size_t errlen)
{
	int rc = is_gone(port, life) ? -ENODEV : rte_eth_dev_close(port);
	if (rc < 0 && (rc != -ENODEV || life))
		return failf(err, errlen, "closing port %u: %d (%s)", port, rc,
			     rte_strerror(-rc));
	return 0;
}

int pio_promiscuous(uint16_t port, int on, char *err, size_t errlen)
{
	int rc = on ? rte_eth_promiscuous_enable(port) : rte_eth_promiscuous_disable(port);
	if (rc == -ENOTSUP)
		return PIO_ENOTSUP;
	if (rc != 0)
		return failf(err, errlen, "promiscuous mode on port %u: %d (%s)", port, rc,
			     rte_strerror(-rc));
	return 0;
}

int pio_promiscuous_now(uint16_t port) { return rte_eth_promiscuous_get(port); }

int pio_link_status(uint16_t port, int *up, uint32_t *speed_mbps)
{
	struct rte_eth_link link;

	memset(&link, 0, sizeof(link));
	if (rte_eth_link_get_nowait(port, &link) != 0)
		return -1;
	*up = link.link_status == RTE_ETH_LINK_UP;
	*speed_mbps = link.link_speed;
	return 0;
}

/* -------------------------------------------------------------- the memory */

int pio_region_reserve(const char *name, size_t size, size_t align, int socket,
		       void **addr, uint64_t *page_size, char *err, size_t errlen)
{
	const struct rte_memzone *mz;

	/* Contiguous in this process's address space, which every memzone is;
	 * not RTE_MEMZONE_IOVA_CONTIG. Where the NIC uses physical addresses
	 * that flag asks for the whole region on physically adjacent pages,
	 * which sixteen megabytes of 2 MB pages rarely are, and nothing here
	 * needs it: the mempools are populated a page at a time. */
	mz = rte_memzone_reserve_aligned(name, size, socket, 0, align);
	if (!mz && rte_errno == EEXIST)
		return failf(err, errlen, "the frame memory for this port already exists: "
			     "is the device already open in this process?");
	if (!mz)
		return failf(err, errlen, "reserving %zu bytes of frame memory: %s "
			     "(are enough hugepages reserved? %zu MB are needed, and a device "
			     "addressing memory physically cannot run without them)",
			     size, rte_strerror(rte_errno), (size + (1 << 20) - 1) >> 20);
	*addr = mz->addr;
	*page_size = mz->hugepage_sz;
	return 0;
}

int pio_region_free(const char *name, char *err, size_t errlen)
{
	const struct rte_memzone *mz = rte_memzone_lookup(name);
	if (!mz)
		return 0;
	if (rte_memzone_free(mz) != 0)
		return failf(err, errlen, "freeing the frame memory");
	return 0;
}

/* ------------------------------------------------------------ the fast path */

uint16_t pio_rx_burst(uint16_t port, uint16_t q, uint64_t *mbufs, uint16_t n)
{
	return rte_eth_rx_burst(port, q, (struct rte_mbuf **)mbufs, n);
}

uint16_t pio_tx_burst(uint16_t port, uint16_t q, uint64_t *mbufs, uint16_t n)
{
	return rte_eth_tx_burst(port, q, (struct rte_mbuf **)mbufs, n);
}

void pio_tx_poke(uint16_t port, uint16_t q, int how, uint32_t most)
{
	if (how == PIO_POKE_BURST) {
		rte_eth_tx_burst(port, q, NULL, 0);
		return;
	}
	if (how != PIO_POKE_CLEANUP || rte_eth_tx_done_cleanup(port, q, most) == -ENOTSUP)
		rte_eth_tx_descriptor_status(port, q, 0);
}

/* ------------------------------------------------------------ the steering */

int pio_flow_isolate(uint16_t port, int set, char *err, size_t errlen)
{
	struct rte_flow_error fe;

	memset(&fe, 0, sizeof(fe));
	if (rte_flow_isolate(port, set, &fe) != 0)
		return failf(err, errlen, "isolated mode: %s",
			     fe.message ? fe.message : "not supported by this driver");
	return 0;
}

int pio_flow_create(uint16_t port, const struct pio_match *m, uint16_t *queues,
		    uint16_t nq, int validate_only, char *err, size_t errlen)
{
	struct rte_flow_attr attr;
	struct rte_flow_item items[6];
	struct rte_flow_action actions[2];
	struct rte_flow_item_eth eth_spec, eth_mask;
	struct rte_flow_item_vlan vlan_spec, vlan_mask;
	struct rte_flow_item_ipv4 ip_spec, ip_mask;
	struct rte_flow_item_udp udp_spec, udp_mask;
	struct rte_flow_item_tcp tcp_spec, tcp_mask;
	struct rte_flow_action_rss rss;
	struct rte_flow_action_queue queue;
	struct rte_flow_error fe;
	int n = 0, need_ip;

	memset(&attr, 0, sizeof(attr));
	memset(items, 0, sizeof(items));
	memset(actions, 0, sizeof(actions));
	memset(&eth_spec, 0, sizeof(eth_spec));
	memset(&eth_mask, 0, sizeof(eth_mask));
	memset(&vlan_spec, 0, sizeof(vlan_spec));
	memset(&vlan_mask, 0, sizeof(vlan_mask));
	memset(&ip_spec, 0, sizeof(ip_spec));
	memset(&ip_mask, 0, sizeof(ip_mask));
	memset(&udp_spec, 0, sizeof(udp_spec));
	memset(&udp_mask, 0, sizeof(udp_mask));
	memset(&tcp_spec, 0, sizeof(tcp_spec));
	memset(&tcp_mask, 0, sizeof(tcp_mask));
	memset(&rss, 0, sizeof(rss));
	memset(&queue, 0, sizeof(queue));
	memset(&fe, 0, sizeof(fe));

	attr.ingress = 1;

	/* The items go in ascending protocol order, which the API requires. */
	items[n].type = RTE_FLOW_ITEM_TYPE_ETH;
	if (m->have_mac || m->have_ether_type) {
		if (m->have_mac) {
			memcpy(eth_spec.hdr.dst_addr.addr_bytes, m->dst_mac, 6);
			memset(eth_mask.hdr.dst_addr.addr_bytes, 0xff, 6);
		}
		if (m->have_ether_type) {
			eth_spec.hdr.ether_type = rte_cpu_to_be_16(m->ether_type);
			eth_mask.hdr.ether_type = RTE_BE16(0xffff);
		}
		items[n].spec = &eth_spec;
		items[n].mask = &eth_mask;
	}
	n++;

	if (m->vlan >= 0) {
		vlan_spec.hdr.vlan_tci = rte_cpu_to_be_16((uint16_t)m->vlan);
		vlan_mask.hdr.vlan_tci = RTE_BE16(0x0fff);
		items[n].type = RTE_FLOW_ITEM_TYPE_VLAN;
		items[n].spec = &vlan_spec;
		items[n].mask = &vlan_mask;
		n++;
	}

	need_ip = m->src_mask || m->dst_mask || m->have_proto ||
		  m->have_src_port || m->have_dst_port;
	if (need_ip) {
		items[n].type = RTE_FLOW_ITEM_TYPE_IPV4;
		if (m->src_mask || m->dst_mask || m->have_proto) {
			ip_spec.hdr.src_addr = m->src_ip;
			ip_mask.hdr.src_addr = m->src_mask;
			ip_spec.hdr.dst_addr = m->dst_ip;
			ip_mask.hdr.dst_addr = m->dst_mask;
			if (m->have_proto) {
				ip_spec.hdr.next_proto_id = m->ip_proto;
				ip_mask.hdr.next_proto_id = 0xff;
			}
			items[n].spec = &ip_spec;
			items[n].mask = &ip_mask;
		}
		n++;
	}

	if (m->have_src_port || m->have_dst_port) {
		if (m->ip_proto == IPPROTO_TCP) {
			if (m->have_src_port) {
				tcp_spec.hdr.src_port = rte_cpu_to_be_16(m->src_port);
				tcp_mask.hdr.src_port = RTE_BE16(0xffff);
			}
			if (m->have_dst_port) {
				tcp_spec.hdr.dst_port = rte_cpu_to_be_16(m->dst_port);
				tcp_mask.hdr.dst_port = RTE_BE16(0xffff);
			}
			items[n].type = RTE_FLOW_ITEM_TYPE_TCP;
			items[n].spec = &tcp_spec;
			items[n].mask = &tcp_mask;
		} else {
			if (m->have_src_port) {
				udp_spec.hdr.src_port = rte_cpu_to_be_16(m->src_port);
				udp_mask.hdr.src_port = RTE_BE16(0xffff);
			}
			if (m->have_dst_port) {
				udp_spec.hdr.dst_port = rte_cpu_to_be_16(m->dst_port);
				udp_mask.hdr.dst_port = RTE_BE16(0xffff);
			}
			items[n].type = RTE_FLOW_ITEM_TYPE_UDP;
			items[n].spec = &udp_spec;
			items[n].mask = &udp_mask;
		}
		n++;
	}
	items[n].type = RTE_FLOW_ITEM_TYPE_END;

	if (nq > 1) {
		rss.queue = queues;
		rss.queue_num = nq;
		rss.types = RTE_ETH_RSS_IP | RTE_ETH_RSS_UDP | RTE_ETH_RSS_TCP;
		actions[0].type = RTE_FLOW_ACTION_TYPE_RSS;
		actions[0].conf = &rss;
	} else {
		queue.index = queues[0];
		actions[0].type = RTE_FLOW_ACTION_TYPE_QUEUE;
		actions[0].conf = &queue;
	}
	actions[1].type = RTE_FLOW_ACTION_TYPE_END;

	if (rte_flow_validate(port, &attr, items, actions, &fe) != 0)
		return failf(err, errlen, "this device will not match that: %s",
			     fe.message ? fe.message : "refused with no reason given");
	if (validate_only)
		return 0;
	if (!rte_flow_create(port, &attr, items, actions, &fe))
		return failf(err, errlen, "installing the rule: %s",
			     fe.message ? fe.message : "refused with no reason given");
	return 0;
}

int pio_flow_flush(uint16_t port, char *err, size_t errlen)
{
	struct rte_flow_error fe;

	memset(&fe, 0, sizeof(fe));
	if (rte_flow_flush(port, &fe) != 0)
		return failf(err, errlen, "removing the steering rules: %s",
			     fe.message ? fe.message : "refused");
	return 0;
}

/* --------------------------------------------------------------- the counts */

int pio_stats(uint16_t port, struct pio_stats *out, char *err, size_t errlen)
{
	struct rte_eth_stats st;

	if (rte_eth_stats_get(port, &st) != 0)
		return failf(err, errlen, "reading the counters of port %u", port);
	out->ipackets = st.ipackets;
	out->opackets = st.opackets;
	out->ibytes = st.ibytes;
	out->obytes = st.obytes;
	out->imissed = st.imissed;
	out->ierrors = st.ierrors;
	out->oerrors = st.oerrors;
	out->rx_nombuf = st.rx_nombuf;
	return 0;
}

/* The name buffer is handed across as fixed-width rows so that Go can slice it
 * without a second pass; DPDK's own name struct has to agree about the width. */
_Static_assert(RTE_ETH_XSTATS_NAME_SIZE == PIO_XSTAT_NAME_LEN,
	       "rte_eth_xstat_name is not PIO_XSTAT_NAME_LEN bytes");

int pio_xstats_count(uint16_t port, char *err, size_t errlen)
{
	int n = rte_eth_xstats_get_names(port, NULL, 0);

	if (n < 0)
		return failf(err, errlen, "counting the named counters of port %u", port);
	return n;
}

int pio_xstats(uint16_t port, char *names, uint64_t *values, int n,
	       char *err, size_t errlen)
{
	struct rte_eth_xstat_name *xn = NULL;
	struct rte_eth_xstat *xv = NULL;
	int named, valued, i, rc = -1;

	if (n <= 0)
		return 0;
	xn = rte_zmalloc(NULL, (size_t)n * sizeof(*xn), 0);
	xv = rte_zmalloc(NULL, (size_t)n * sizeof(*xv), 0);
	if (!xn || !xv) {
		failf(err, errlen, "allocating room for %d named counters", n);
		goto out;
	}

	named = rte_eth_xstats_get_names(port, xn, (unsigned)n);
	if (named < 0) {
		failf(err, errlen, "reading the counter names of port %u", port);
		goto out;
	}
	if (named > n)
		named = n;
	valued = rte_eth_xstats_get(port, xv, (unsigned)n);
	if (valued < 0) {
		failf(err, errlen, "reading the named counters of port %u", port);
		goto out;
	}
	if (valued > n)
		valued = n;

	/* A value carries the index of its own name rather than matching by
	 * position, and the driver is free to leave gaps, so the names go out
	 * in full and the values are placed by the id each one came with. */
	memset(values, 0, (size_t)named * sizeof(*values));
	for (i = 0; i < named; i++)
		memcpy(names + (size_t)i * PIO_XSTAT_NAME_LEN, xn[i].name,
		       PIO_XSTAT_NAME_LEN);
	for (i = 0; i < valued; i++)
		if (xv[i].id < (uint64_t)named)
			values[xv[i].id] = xv[i].value;
	rc = named;
out:
	rte_free(xn);
	rte_free(xv);
	return rc;
}
