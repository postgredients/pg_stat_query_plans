# contrib/pg_stat_query_plans/Makefile

MODULE_big = pg_stat_query_plans
OBJS = \
	$(WIN32RES) \
	pg_stat_query_plans.o \
	pg_stat_query_plans_storage.o \
	pg_stat_query_plans_parser.o \
	pg_stat_query_plans_id.o

EXTENSION = pg_stat_query_plans
DATA = pg_stat_query_plans--1.0.sql
PGFILEDESC = "pg_stat_query_plans - execution statistics and plans of SQL statements"

ifneq ($(shell uname), SunOS)
LDFLAGS+=-Wl,--build-id
endif

SHLIB_LINK += $(filter -llz4,$(shell $(PG_CONFIG) --libs))

PG_CPPFLAGS = -DPGQP_ASSERT_CHECKING

REGRESS_OPTS = --temp-config $(top_srcdir)/contrib/pg_stat_query_plans/pg_stat_query_plans.conf
# Disabled because these tests require "shared_preload_libraries=pg_stat_statements",
# which typical installcheck users do not have (e.g. buildfarm clients).
NO_INSTALLCHECK = 1

TAP_TESTS = 0

# contrib-global.mk defines check targets only when REGRESS is already set.
REGRESS = select dml cursors utility

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_stat_query_plans
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# Use MAJORVERSION only after including PGXS/Makefile.global, where it is set.
# level_tracking uses MERGE (PostgreSQL 15+), but its output varies by server
# version. PostgreSQL 18 also changed EXPLAIN ANALYZE row formatting.
ifneq ($(filter 15 16 17 18 19,$(MAJORVERSION)),)
REGRESS += level_tracking
endif
REGRESS += planning planner_nesting user_activity wal privileges
# psql's \parse and \bind_named commands used by extended.sql were added in
# PostgreSQL 18.
ifneq ($(filter 18 19,$(MAJORVERSION)),)
REGRESS += extended
endif
# MERGE RETURNING is available starting with PostgreSQL 17.
ifneq ($(filter 17 18 19,$(MAJORVERSION)),)
REGRESS += merge_returning
endif
REGRESS += minmax timing cleanup

LZ4_CONFIGURED = $(findstring --with-lz4,$(shell $(PG_CONFIG) --configure))
ifneq ($(LZ4_CONFIGURED),)
REGRESS += lz4
endif

check-storage-arena-reset:
	$(MAKE) check REGRESS=storage_arena_reset \
		REGRESS_OPTS='--temp-config $(CURDIR)/tests/storage_arena_reset.conf'

.PHONY: check-storage-arena-reset
