.PHONY: bench bench-quick bench-new

# Full baseline run: 10 counts × 2s/bench, written to bench/baseline.txt.
bench:
	@mkdir -p bench
	go test -bench=. -benchmem -benchtime=2s -count=10 -run=^$$ ./... | tee bench/baseline.txt

# Smoke run for development; ~1 minute end-to-end.
bench-quick:
	go test -bench=. -benchmem -benchtime=1s -count=1 -run=^$$ ./...

# Same run, written to bench/new.txt so it can be compared with the baseline.
bench-new:
	go test -bench=. -benchmem -benchtime=2s -count=10 -run=^$$ ./... | tee bench/new.txt
