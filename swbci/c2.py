E = 'core/host/master/expand.go'
M = [
 ('a smaller store is not waited for', E, 'case len(small) != 0:', 'case false && len(small) != 0:'),
 ('a minority is enough', E, 'case len(stores) < need:', 'case false && len(stores) < need:'),
 ('the answer does not wait for the primary', E, 'if stores[primary].ServedBytes < size {', 'if false && stores[primary].ServedBytes < size {'),
 ('a replica that says no size takes part', E, 'if f.StoreBytes == 0 || f.ServedBytes == 0 {', 'if _ = f; false {'),
 ('hosts are shown less than before the first expansion', E, 'shown = max(shown, stores[primary].ServedBytes)', '_ = primary'),
 ('a replica with a small store may be the primary', E, '		s.Eligible = false\n', ''),
 ('the answer does not wait for the other replicas', E, 'if f.ServedBytes != 0 && f.ServedBytes < size {', 'if _ = f; false {'),
 ('a replica with no served size holds the answer', E, 'if f.ServedBytes != 0 && f.ServedBytes < size {', 'if f.ServedBytes < size {'),
]
