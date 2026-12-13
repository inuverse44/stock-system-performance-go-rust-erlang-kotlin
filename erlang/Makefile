ERLC_FLAGS = -Wall +warnings_as_errors -I include

all:
	mkdir -p ebin
	erlc $(ERLC_FLAGS) -o ebin src/*.erl

test: all
	erlc $(ERLC_FLAGS) -o ebin test/*.erl
	erl -noshell -pa ebin -eval 'case eunit:test(stock_tests, []) of ok -> halt(0); _ -> halt(1) end'

clean:
	rm -rf ebin
