F='cmd/blockvolume/main.go'
M=[
('the size alone makes it grow',F,'	if !f.durableGrow {\n','	if !f.durableGrow && !f.durableBlocksGiven {\n'),
('the flag does nothing',F,'	if !f.durableGrow {\n','	if f.durableGrow || !f.durableGrow {\n'),
('the default size is taken for one that was asked for',F,'if f.durableGrow && !f.durableBlocksGiven {','if false && !f.durableBlocksGiven {'),
('on by default',F,'"durable-grow", false,','"durable-grow", true,'),
]
