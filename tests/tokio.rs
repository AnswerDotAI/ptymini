use ptymini::{PtyCore, PtyEvent, PtyWatch, SpawnOptions};

#[test]
fn watch_reader_text_reader_lifecycle() {
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
        let argv = vec!["sh".into(), "-c".into(), "printf h; read _; printf 0123456789ok; exit 7".into()];
        let watch = PtyWatch::new(PtyCore::spawn(&argv, SpawnOptions { buffer_bytes: 8, cooked: false, ..Default::default() }).unwrap());
        let (mut raw, mut text) = (watch.reader(), watch.text_reader());
        assert_eq!(raw.next().await, Some((b"h".to_vec(), 0)));
        assert_eq!(text.next().await, Some(PtyEvent::Text("h".into())));
        watch.write(b"\n").await.unwrap();
        watch.wait_exit().await;
        assert_eq!((text.next().await, text.next().await, text.next().await), (Some(PtyEvent::Gap(4)), Some(PtyEvent::Text("456789ok".into())), None));
        assert_eq!((raw.exit_code(), text.exit_code()), (Some(7), Some(7)));
        assert!(watch.terminate(false).await);
    });
}
