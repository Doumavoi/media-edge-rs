# media-edge-rs

High-performance Rust streaming edge proxy sitting in front of Jellyfin (behind Traefik) for Jellyfin & Infuse clients:

1. **Direct-Play bypass (raw ext4, zero .NET / zero `mergerfs` FUSE):** validates the caller's Jellyfin token, resolves the file directly onto `/disk1` or `/disk2`, and serves RFC 9110 `HTTP Range` streams with `posix_fadvise(SEQUENTIAL | WILLNEED)` and 256 KiB streaming chunks.
2. **RAM FIFO poster cache (`/Items/*/Images/*`):** serves posters and backdrops in < 0.5 ms from RAM even when the host SSD is under load.
3. **Predictive Next-Episode Prefetcher (Kafka `now-playing` + Direct Play triggers):** prewarms the first 64 MiB + last 8 MiB (Matroska `Cues` index) of episode `N+1` into the Linux kernel page cache before the credits roll.
4. **Full transparent fallback:** WebSockets (`/socket`), HLS transcodes, `InfuseSync`, and all API calls stream transparently to Jellyfin.
