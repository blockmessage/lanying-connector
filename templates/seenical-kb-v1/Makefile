GITBOOK ?= gitbook
PORT ?= 4000

.PHONY: build serve refine package

build: build-native
	$(MAKE) refine

.PHONY: build-native
build-native:
ifneq ($(filter package,$(MAKECMDGOALS)),)
	$(RM) book.tar.gz
endif
	python3 scripts/build_languages.py $(GITBOOK)

serve: build
	python3 -m http.server $(PORT) --bind 127.0.0.1 --directory .build/_book

refine:
	python3 scripts/language_layout.py

package: build-native
	python3 scripts/language_layout.py --archive book.tar.gz
