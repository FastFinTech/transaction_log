check that StorageProvider::maximum_log_file doesn't walk ALL files/folders, but goes directly to the maximum folder/file available
    line 295 orders directories in descending order (correct)
    then line 360 reverses the order again