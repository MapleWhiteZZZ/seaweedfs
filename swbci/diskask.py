d = 'core/frontend/durable/storage_adapter.go'
M = [
    ('every error asks the next primary', d, ' || !fromTheDisk(err, fault)', ''),
    ('another error of the disk is an I/O error', d, 'return err == syscall.EIO || err == syscall.EROFS || err == syscall.ENOSPC || err == syscall.EDQUOT || errors.Is(fault, err)', 'return err == syscall.EIO || err == syscall.ENOSPC || err == syscall.EDQUOT || errors.Is(fault, err)'),
    ('a cause in a list is not seen', d, 'return slices.ContainsFunc(e.Unwrap(), func(cause error) bool { return fromTheDisk(cause, fault) })', 'return false && slices.Contains([]error{}, err)'),
    ('the cause is not looked for', d, 'return fromTheDisk(cause, fault)\n\t\t}', 'return false\n\t\t}'),
    ('a sync that was not admitted asks too', d, '\trelease, err := b.admitPrecopy(ctx, b.admit)\n\tif err != nil {\n\t\treturn err\n', '\trelease, err := b.admitPrecopy(ctx, b.admit)\n\tif err != nil {\n\t\treturn fmt.Errorf("%w: %w", frontend.ErrEffectUncertain, err)\n'),
]
