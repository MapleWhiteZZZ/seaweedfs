M=[
('a Deployment in the list does not count', 'cmd/blockmaster/main.go', '\t\t\t\t\tleft[volume] = append(left[volume], d.Labels[launcher.LabelReplica])\n', ''),
('the Deployments of the last volume are not looked for', 'cmd/blockmaster/main.go', 'add(cmp.Or(fallback, launcher.DefaultNamespace))', 'add(cmp.Or(fallback, ""))'),
]
