variable "region" {
  description = "Región de AWS. Todo el proyecto vive en us-east-1."
  type        = string
  default     = "us-east-1"
}

variable "proyecto" {
  description = "Prefijo de todos los recursos."
  type        = string
  default     = "dengue-geresa"
}

variable "vence" {
  description = "Fecha (AAAA-MM-DD) en que se destruye todo; va como etiqueta."
  type        = string
  validation {
    condition     = can(regex("^\\d{4}-\\d{2}-\\d{2}$", var.vence))
    error_message = "Use el formato AAAA-MM-DD."
  }
}

variable "athena_limite_bytes" {
  description = "Máximo de bytes que puede escanear una consulta de Athena (a US$ 5 por TB, 1 GiB cuesta menos de US$ 0.005)."
  type        = number
  default     = 1073741824
}

variable "zona" {
  description = "Zona de disponibilidad de la subred de EMR (fija: la capacidad Spot varía entre zonas)."
  type        = string
  default     = "us-east-1a"
}
