T='core/rpc/link/tls.go'
M=[
('only the first address',T,'state.Addresses = append(state.Addresses, resolver.Address{Addr: addr, ServerName: addr})','if len(state.Addresses) == 0 {\n				state.Addresses = append(state.Addresses, resolver.Address{Addr: addr, ServerName: addr})\n			}'),
('the name of the list is checked, not of the host',T,'resolver.Address{Addr: addr, ServerName: addr}','resolver.Address{Addr: addr}'),
('an address without a port is taken',T,'if _, _, err := net.SplitHostPort(addr); err != nil {','if _, _, err := net.SplitHostPort(addr); err != nil && false {'),
('the list is one address',T,'if strings.Contains(target, ",") {','if strings.Contains(target, ";") {'),
]
