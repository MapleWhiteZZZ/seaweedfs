F='core/frontend/iscsi/target.go'
V='core/frontend/vanished_host_linux.go'
M=[
('the iSCSI target sets no limit',F,'		if err := frontend.EndIfHostVanishes(conn); err != nil {\n','		if err := error(nil); err != nil {\n'),
('the limit is in the wrong unit',V,'int(vanishedHostLimit.Milliseconds())','int(vanishedHostLimit.Seconds())'),
("the probes come at Go's interval",V,', Interval: 5 * time.Second}','}'),
]
