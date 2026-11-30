package demo.chat.web

/** Request body of `POST /api/messages`. Fields are nullable so validation can return a 400 with a clear message. */
data class PostMessageInputModel(val user: String?, val text: String?)
