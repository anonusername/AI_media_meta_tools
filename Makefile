# AI_media_meta_tools — build / test / parity gate (Phase 4)
#
# Targets:
#   build        shaded Java jar + Python deps
#   test         Python oracle (sample gallery) + Java unit tests
#   parity       parity gate on the committed sample gallery (CI-runnable)
#   parity-bulk  parity gate on the local 100-CBZ set (NVMe, not committed)
#
# Override PARITY_SET to point at another bulk set:
#   make parity-bulk PARITY_SET=G:/.../parity_set_100

PYTHON ?= python
MVN    ?= mvn

PARITY_SET ?= G:/TachiModTestData/__test_data_from_user/parity_set_100

.PHONY: all build test parity parity-bulk clean

all: build test parity

build:
	$(MVN) -q -f java/pom.xml -DskipTests package
	$(PYTHON) -m pip install --quiet --disable-pip-version-check -r python/requirements.txt

test:
	$(PYTHON) -X utf8 python/scan_for_metadata/test_samples.py
	$(MVN) -q -f java/pom.xml test

parity:
	$(PYTHON) -X utf8 tools/parity_check.py --scan-dir testdata/samples

parity-bulk:
	$(PYTHON) -X utf8 tools/parity_check.py --scan-dir $(PARITY_SET)

clean:
	$(MVN) -q -f java/pom.xml clean
