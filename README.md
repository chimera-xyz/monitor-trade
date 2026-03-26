# Local Screen Stream

App lokal kecil buat nampilin screen share laptop ke TV melalui browser di jaringan yang sama.

## Jalanin

```bash
cd /Users/raihancarjasti/Desktop/local-screen-stream
npm start
```

## Cara pakai

1. Di laptop, buka `http://localhost:3000/sender`
2. Copy URL display langsung yang muncul di halaman sender
3. Di TV, buka URL itu, misalnya `http://IP-LAPTOP:3000/display/PNARCN`
4. Di laptop, klik `Start Screen Share`

## Catatan

- Laptop dan TV harus ada di jaringan yang sama.
- Halaman sender sebaiknya tetap dibuka lewat `localhost`, bukan IP LAN.
- Browser TV harus mendukung WebRTC. Kalau browser TV terlalu lawas, stream bisa gagal.
- Navbar browser TV tidak bisa dipaksa hilang total oleh web biasa. Kalau browser TV mendukung fullscreen, tekan `Enter/OK` sekali atau pakai mode fullscreen browser.
- Ini POC lokal. Belum ada auth, recording, multi-viewer, atau adaptive bitrate.
