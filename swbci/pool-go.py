M='cmd/sw-block/main.go'
S='charts/seaweed-block/templates/cluster-spec-configmap.yaml'
B='charts/seaweed-block/templates/blockmaster.yaml'
M_=M
M=[
('the generated file has the size under another key',M_,'`yaml:"totalBytes"`','`yaml:"pool"`'),
('the generator ignores --pool-size',M_,'TotalBytes:           poolBytes,','TotalBytes:           1 << 30,'),
('no warning about the default',M_,'	if poolSize == "" {\n		fmt.Fprintln(stdout, "warning=','	if false {\n		fmt.Fprintln(stdout, "warning='),
('the warning is always there',M_,'	if poolSize == "" {\n		fmt.Fprintln(stdout, "warning=','	if true {\n		fmt.Fprintln(stdout, "warning='),
]
