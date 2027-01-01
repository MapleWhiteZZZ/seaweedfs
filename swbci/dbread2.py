M=[
('a run from the middle of a block','core/frontend/durable/storage_adapter.go',
 'pos%bs == 0 && int64(len(buf)) >= 2*bs',
 'int64(len(buf)) >= 2*bs'),
('a part of a block in the run','core/frontend/durable/storage_adapter.go',
 'buf[:int64(len(buf))/bs*bs]',
 'buf'),
]
