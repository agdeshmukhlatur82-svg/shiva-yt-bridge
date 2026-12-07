@app.route("/tts", methods=["GET", "POST"])
def tts_endpoint():
    if edge_tts is None:
        return "edge-tts not installed", 500

    if request.method == "POST":
        data = request.get_json(silent=True) or {}
        raw_text = data.get("text") or request.form.get("text", "")
        voice = data.get("voice") or request.form.get("voice") or "mr-IN-ManoharNeural"
    else:
        raw_text = request.args.get("text", "")
        voice = request.args.get("voice", "mr-IN-ManoharNeural")

    clean_text = clean_tts_text(raw_text)
    if not clean_text:
        return "Empty text", 400

    try:
        mp3_data = synthesize_edge_tts(clean_text, voice=voice.strip() or "mr-IN-ManoharNeural")
        if not mp3_data:
            return "TTS generation failed", 502

        return Response(
            mp3_data,
            mimetype="audio/mpeg",
            headers={
                "Content-Length": str(len(mp3_data)),
                "Cache-Control": "no-cache",
                "Connection": "close"
            }
        )
    except Exception as e:
        print("TTS Error:", e)
        return f"TTS Error: {e}", 500
