F='core/frontend/durable/io_status.go'
M=[
('a request that failed counts as done',F,'	case *err == nil:\n','	case n != nil || *err == nil:\n'),
('the classes are swapped',F,'== frontend.BackendErrorPermanent:','!= frontend.BackendErrorPermanent:'),
('a permanent error never ends',F,' - s.Retryable - s.Permanent',' - s.Retryable'),
('every volume counts discards',F,'	if b.discardUnit != 0 {\n','	{\n'),
]
