M=[
('it runs beside a blockvolume of the volume', 'cmd/sw-block/remove_dir.go', '\tif err := hold.Take(*lockDir, *volume); err != nil {', '\tif err := hold.Take(*lockDir, *volume); err != nil && *volume == "" {'),
('a link on the way is followed', 'cmd/sw-block/remove_dir.go', '\t\tif err == nil && !info.IsDir() {', '\t\tif err == nil && !info.IsDir() && info.Mode().IsRegular() {'),
('the directory of every volume of a replica goes', 'cmd/sw-block/remove_dir.go', '(*path == *base || !strings.Contains(name, "/"))', '*path == *base'),
]
