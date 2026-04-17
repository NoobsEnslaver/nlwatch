# nlwatch
Простая мониторилка событий netlink - подписывается на события и публикует их в консоль, фильтруя и форматируя согласно параметрам. Пока что поддерживаются события links, addrs, routes.

## Сборка
```
make build grant-caps
```

## Использование
```
./nlwatch --help
Usage of ./nlwatch:
  -addrs string
        list of addr masks (CIDR), comma separated ('all' for all events, no events by default). Example: -addrs 127.0.0.0/8,192.168.0.0/16
  -chan-size int
        optimization - increase for intensive scenarious, default: 20 (default 20)
  -format string
        human|json, default: human (default "human")
  -link-info-fields string
        statistics,parent_index,flags,slave_type,oper_state,encap_type,xdp,all_multi,alias,master_index,tx_q_len,hw_addr,vfs,phys_switch_id,promisc,name,type,parent_dev,alt_names,mtu,index,perm_hw_addr,group,net_ns_id,prot_info,multi (default "name,flags")
  -links string
        list of monitored links ('all' for all links, no events by default). Example: -links eth0,eth1
  -list-addrs
        list existing addrs before updates, default: true (default true)
  -list-links
        list existing links before updates, default: true (default true)
  -list-routes
        list existing routes before updates, default: true (default true)
  -nss string
        list of monitored network namespaces (comma separated), 'host' for current ns. Example: -ns host,data (default "host")
  -recv-timeout int
        netlink connection param, in seconds
  -routes string
        list of route dest masks (CIDR), comma separated ('all' for all events). Example: -addrs 127.0.0.0/8,192.168.0.0/16
  -show-diff
        colorize diff, default: true (default true)
  -skip-empty-diff
        don't report events where changed fields are filtered, default: true (default true)
```

## Пример
Просто мониторим всё командой `./nlwatch --addrs all --links all --routes all --link-info-fields name,flags,type`
![Пример](example.jpg)
