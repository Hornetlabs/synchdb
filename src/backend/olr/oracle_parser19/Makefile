# Share SynchDB's Oracle grammar, but always use the target server's node
# layouts and catalog headers. Keep generated files separate from PG18.
MODULE_big = libsynchdb_oracle_parser
OBJS = ora_keywords.o ora_gram.o ora_scan.o liboracle_parser.o
SHARED_PARSER = ../oracle_parser18
PG_CPPFLAGS = -I./shared
EXTRA_CLEAN = ora_gram.c ora_gram.h ora_scan.c shared

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/synchdb/src/backend/olr/oracle_parser19
top_builddir = ../../../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# Only expose the standalone parser's private headers on the include path.
shared/.stamp: $(wildcard $(SHARED_PARSER)/include/oracle_parser/*.h) \
              $(SHARED_PARSER)/include/parser/parser.h \
              $(SHARED_PARSER)/include/utils/ora_compatible.h \
              $(SHARED_PARSER)/ora_gramparse.h $(SHARED_PARSER)/ora_kwlist_d.h
	mkdir -p shared
	cp -R $(SHARED_PARSER)/include/oracle_parser $(SHARED_PARSER)/include/parser $(SHARED_PARSER)/include/utils shared/
	cp $(SHARED_PARSER)/ora_gramparse.h $(SHARED_PARSER)/ora_kwlist_d.h shared/
	touch $@

vpath liboracle_parser.c $(SHARED_PARSER)
vpath ora_keywords.c $(SHARED_PARSER)

ora_gram.c: $(SHARED_PARSER)/ora_gram.y
	$(BISON) $(BISONFLAGS) -d -o $@ $<

ora_gram.h: ora_gram.c
	touch $@

ora_scan.c: $(SHARED_PARSER)/ora_scan.l
	$(FLEX) -CF -p -p -o$@ $<

$(OBJS) $(OBJS:.o=.bc): shared/.stamp ora_gram.h pg19_compat.h \
                         $(SHARED_PARSER)/include/nodes/ora_nodes.h \
                         $(SHARED_PARSER)/include/nodes/nodetags_ext.h
