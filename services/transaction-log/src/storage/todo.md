# Storage TODO

Check that `StorageProvider::maximum_log_file` goes directly to the maximum
available directory and file without walking every file and directory.

- Line 295 correctly orders directories in descending order.
- Line 360 reverses the order again.
