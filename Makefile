all: build

build:
	go build

grant-caps:
	sudo setcap cap_sys_admin,cap_net_admin+eip ./nlwatch
